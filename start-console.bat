@echo off
REM 启动 TrainInfer Console，配置允许的 Origin
REM 使用方法：双击运行或命令行执行

REM 设置允许的 Origin（支持多个，用逗号分隔）
set CONSOLE_ALLOWED_ORIGINS=http://localhost:8080,http://127.0.0.1:8080,http://localhost:8081,http://127.0.0.1:8081

REM 启动服务器
cd /d E:\trainInfer\console
python server.py --port 8081

pause