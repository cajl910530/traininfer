"""Single-device rollout / grouped policy update smoke test."""

import argparse
import json
from time import perf_counter

import torch
from torch import nn

VOCAB = 8
GROUP = 16
RESPONSE_LENGTH = 4


class Policy(nn.Module):
    def __init__(self):
        super().__init__()
        self.embedding = nn.Embedding(VOCAB, 32)
        self.decoder = nn.GRU(32, 32, batch_first=True)
        self.head = nn.Linear(32, VOCAB)

    def forward(self, tokens):
        hidden, _ = self.decoder(self.embedding(tokens))
        return self.head(hidden)


def load_policy(weights, device):
    policy = Policy()
    policy.load_state_dict(weights)
    return policy.to(device)


def release_cache(device):
    if device.type == "cuda":
        torch.cuda.synchronize(device)
        torch.cuda.empty_cache()


@torch.no_grad()
def rollout(policy, device):
    policy.eval()
    prompts = torch.arange(VOCAB, device=device).repeat_interleave(GROUP)
    tokens = prompts[:, None]
    old_log_probs = []
    for _ in range(RESPONSE_LENGTH):
        distribution = torch.distributions.Categorical(logits=policy(tokens)[:, -1])
        action = distribution.sample()
        old_log_probs.append(distribution.log_prob(action))
        tokens = torch.cat((tokens, action[:, None]), dim=1)

    # Synthetic task: continue each prompt with successive token IDs.
    targets = (
        prompts[:, None] + torch.arange(1, RESPONSE_LENGTH + 1, device=device)
    ) % VOCAB
    rewards = (tokens[:, 1:] == targets).float().mean(dim=1)
    return tokens.cpu(), torch.stack(old_log_probs, dim=1).cpu(), rewards.cpu()


def update(policy, batch, device):
    policy.train()
    tokens, old_log_probs, rewards = (tensor.to(device) for tensor in batch)
    grouped = rewards.view(-1, GROUP)
    advantages = (grouped - grouped.mean(dim=1, keepdim=True)) / (
        grouped.std(dim=1, keepdim=True, unbiased=False) + 1e-6
    )
    advantages = advantages.flatten()[:, None]

    # Stateless SGD keeps optimizer residency within this phase.
    optimizer = torch.optim.SGD(policy.parameters(), lr=0.25)
    for _ in range(2):
        log_probs = policy(tokens[:, :-1]).log_softmax(dim=-1)
        selected = log_probs.gather(-1, tokens[:, 1:, None]).squeeze(-1)
        ratio = (selected - old_log_probs).exp()
        loss = -torch.minimum(
            ratio * advantages, ratio.clamp(0.8, 1.2) * advantages
        ).mean()
        if not torch.isfinite(loss).item():
            raise RuntimeError("Non-finite policy loss")
        optimizer.zero_grad(set_to_none=True)
        loss.backward()
        optimizer.step()

    weights = {
        name: tensor.detach().to("cpu", copy=True)
        for name, tensor in policy.state_dict().items()
    }
    if not all(torch.isfinite(tensor).all().item() for tensor in weights.values()):
        raise RuntimeError("Non-finite candidate weights")
    return weights, loss.item()


def run(device, steps):
    torch.manual_seed(42)
    torch.set_num_threads(1)
    weights = Policy().state_dict()
    inference = load_policy(weights, device)
    version = 0
    changed_at_least_once = False
    for step in range(1, steps + 1):
        if device.type == "cuda":
            torch.cuda.reset_peak_memory_stats(device)
        tokens, old_log_probs, rewards = rollout(inference, device)

        start = perf_counter()
        del inference
        release_cache(device)
        trainer = load_policy(weights, device)
        train_start = perf_counter()
        candidate, loss = update(trainer, (tokens, old_log_probs, rewards), device)
        sync_start = perf_counter()

        changed = any(
            not torch.equal(weights[name], tensor) for name, tensor in candidate.items()
        )
        changed_at_least_once |= changed
        del trainer
        release_cache(device)
        inference = load_policy(candidate, device)
        for name, tensor in inference.state_dict().items():
            if not torch.equal(tensor.cpu(), candidate[name]):
                raise RuntimeError(f"Weight verification failed: {name}")
        weights = candidate
        version += 1
        end = perf_counter()
        stats = {
            "step": step,
            "rollout_version": version - 1,
            "published_version": version,
            "reward_mean": rewards.mean().item(),
            "loss": loss,
            "weights_changed": changed,
            "switch_ms": 1000 * (train_start - start + end - sync_start),
        }
        if device.type == "cuda":
            stats["peak_allocated_mib"] = (
                torch.cuda.max_memory_allocated(device) / 2**20
            )
        print(json.dumps(stats), flush=True)

    if not changed_at_least_once:
        raise RuntimeError("No policy update observed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--device", choices=("auto", "cpu", "cuda"), default="auto")
    parser.add_argument("--steps", type=int, default=5)
    args = parser.parse_args()
    if args.steps < 1:
        parser.error("--steps must be positive")
    if args.device == "cuda" and not torch.cuda.is_available():
        parser.error(
            "CUDA unavailable. Use a CUDA-enabled PyTorch build on a GPU host."
        )
    device = args.device
    if device == "auto":
        device = "cuda" if torch.cuda.is_available() else "cpu"
    run(torch.device("cuda:0" if device == "cuda" else device), args.steps)
