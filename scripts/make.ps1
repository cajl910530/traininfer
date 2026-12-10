# Windows 本地等效 make 入口（Makefile 用于 Linux/CI）。
# 用法: pwsh scripts/make.ps1 <target>  或  powershell -File scripts/make.ps1 test-unit
param(
    [Parameter(Position = 0)][ValidateSet("all", "codegen", "test-unit", "test-kind", "test-gpu-single", "test-gpu-multi", "test-tidal", "test", "docker-build", "docker-push", "helm-install", "helm-uninstall", "ci-local")]
    [string]$Target = "all"
)

$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)

function Invoke-Step([string]$label, [scriptblock]$block) {
    Write-Host "==> $label"
    & $block
    if ($LASTEXITCODE -ne 0) { Write-Error "$label failed (exit $LASTEXITCODE)"; exit 1 }
}

switch ($Target) {
    "codegen" {
        Invoke-Step "codegen" { python contracts/codegen/gen_python.py }
    }
    "test-unit" {
        & "$PSScriptRoot\make.ps1" codegen | Out-Null
        if ($LASTEXITCODE -ne 0) { Write-Error "codegen failed (exit $LASTEXITCODE)"; exit 1 }
        Invoke-Step "pytest (CPU layers)" {
            python -m pytest tests/unit tests/contract tests/reference tests/fault tests/e2e -q
        }
        Invoke-Step "go test" { Push-Location operator; go test ./...; Pop-Location }
    }
    "test-kind" {
        $k = Get-Command kind -ErrorAction SilentlyContinue
        $d = Get-Command docker -ErrorAction SilentlyContinue
        if (-not $k -or -not $d) { Write-Host "SKIP: missing kind/docker (see docs/HARDWARE_BLOCKERS.md)"; exit 0 }
        Write-Host "TODO(M2): kind integration harness (see docs/HARDWARE_BLOCKERS.md)"
    }
    "test-gpu-single" {
        python -c "import torch; exit(0 if torch.cuda.is_available() else 1)" 2>$null
        if ($LASTEXITCODE -ne 0) { Write-Host "SKIP: no CUDA device (see docs/HARDWARE_BLOCKERS.md)"; exit 0 }
        python scripts/single_gpu_loop.py --device cuda --steps 5
        python -m worker.run_loop --device cuda --steps 5 --store-dir tmp/ckpt-gpu
        Write-Host "PASS: gpu-single"
    }
    "test-gpu-multi" {
        Write-Host "SKIP: need >=2 CUDA devices / multi-node topology (see docs/HARDWARE_BLOCKERS.md)"
    }
    "test-tidal" {
        Invoke-Step "tidal replay (go)" { Push-Location operator; go test ./internal/tidal/... -v; Pop-Location }
    }
    "docker-build" {
        $Tag = $(if ($env:TAG) { $env:TAG } else { "latest" })
        Invoke-Step "build console" { docker build -t "traininfer/console:$Tag" console/ }
        Invoke-Step "build operator" { docker build -t "traininfer/operator:$Tag" operator/ }
    }
    "docker-push" {
        $Tag = $(if ($env:TAG) { $env:TAG } else { "latest" })
        & "$PSScriptRoot\make.ps1" docker-build | Out-Null
        if ($LASTEXITCODE -ne 0) { Write-Error "docker-build failed (exit $LASTEXITCODE)"; exit 1 }
        Invoke-Step "push images" { docker push "traininfer/console:$Tag"; docker push "traininfer/operator:$Tag" }
    }
    "helm-install" {
        $release = $(if ($env:HELM_RELEASE) { $env:HELM_RELEASE } else { "traininfer" })
        $ns = $(if ($env:HELM_NAMESPACE) { $env:HELM_NAMESPACE } else { "traininfer" })
        Invoke-Step "helm install" { helm install $release "deploy/helm/traininfer/" --namespace $ns --create-namespace }
    }
    "helm-uninstall" {
        $release = $(if ($env:HELM_RELEASE) { $env:HELM_RELEASE } else { "traininfer" })
        $ns = $(if ($env:HELM_NAMESPACE) { $env:HELM_NAMESPACE } else { "traininfer" })
        Invoke-Step "helm uninstall" { helm uninstall $release --namespace $ns 2>$null; exit 0 }
    }
    "ci-local" {
        & "$PSScriptRoot\make.ps1" test-unit | Out-Null
        if ($LASTEXITCODE -ne 0) { Write-Error "test-unit failed (exit $LASTEXITCODE)"; exit 1 }
        Invoke-Step "helm lint + template" {
            helm lint "deploy/helm/traininfer/"
            helm template traininfer "deploy/helm/traininfer/" --namespace traininfer | Out-Null
        }
        Invoke-Step "go build" { Push-Location operator; go build ./...; Pop-Location }
        $d = Get-Command docker -ErrorAction SilentlyContinue
        if ($d) {
            Invoke-Step "docker build console" { docker build -q -t traininfer/console:ci console/ }
            Invoke-Step "docker build operator" { docker build -q -t traininfer/operator:ci operator/ }
        } else { Write-Host "SKIP: docker unavailable" }
        Write-Host "PASS: ci-local"
    }
    "test" {
        & "$PSScriptRoot\make.ps1" test-unit | Out-Null
        if ($LASTEXITCODE -ne 0) { Write-Error "test-unit failed (exit $LASTEXITCODE)"; exit 1 }
        & "$PSScriptRoot\make.ps1" test-tidal | Out-Null
        if ($LASTEXITCODE -ne 0) { Write-Error "test-tidal failed (exit $LASTEXITCODE)"; exit 1 }
    }
    "all" {
        & "$PSScriptRoot\make.ps1" codegen | Out-Null
        if ($LASTEXITCODE -ne 0) { Write-Error "codegen failed (exit $LASTEXITCODE)"; exit 1 }
        & "$PSScriptRoot\make.ps1" test-unit | Out-Null
        if ($LASTEXITCODE -ne 0) { Write-Error "test-unit failed (exit $LASTEXITCODE)"; exit 1 }
    }
}
