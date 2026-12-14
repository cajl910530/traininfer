@echo off
REM TrainInfer v2.1 verification script (Windows version)
REM Verifies all modules work without affecting production environment

setlocal enabledelayedexpansion

echo =========================================
echo TrainInfer v2.1 Verification (Windows)
echo =========================================
echo.

echo 1. Checking port isolation...

REM Check vLLM port 11434
netstat -ano | findstr ":11434.*LISTENING" >nul 2>&1
if %errorlevel% equ 0 (
    echo [!] Port 11434 vLLM is in use - this is normal
) else (
    echo [OK] Port 11434 not in use - vLLM not running
)

REM Check test server port 8081
netstat -ano | findstr ":8081.*LISTENING" >nul 2>&1
if %errorlevel% equ 0 (
    echo [OK] Port 8081 test server is running
) else (
    echo [ERROR] Port 8081 not running - start test server first
    echo Run: python console\server.py --data tmp\console-test --port 8081
    exit /b 1
)

echo.
echo 2. Checking data isolation...

if exist "tmp\console-test" (
    echo [OK] Test data directory exists tmp\console-test
) else (
    echo [ERROR] Test data directory missing
    exit /b 1
)

if exist "tmp\console" (
    echo [OK] Production data directory exists: tmp\console
) else (
    echo [!] Production data directory missing - first run?
)

echo.
echo 3. Checking API health...

powershell -Command "try { $response = Invoke-WebRequest -Uri 'http://127.0.0.1:8081/healthz' -UseBasicParsing -TimeoutSec 5; if ($response.StatusCode -eq 200) { exit 0 } else { exit 1 } } catch { exit 1 }"
if %errorlevel% equ 0 (
    echo [OK] API health check passed
) else (
    echo [ERROR] API health check failed
    exit /b 1
)

echo.
echo 4. Verifying all 9 modules...

REM Verify module API endpoints
set MODULES=handoff-policies handoffs devices/samples cost/reports video/jobs policies/evaluations shadow/sessions versions/models monitoring/health

for %%M in (%MODULES%) do (
    powershell -Command "try { $response = Invoke-WebRequest -Uri 'http://127.0.0.1:8081/api/v2/%%M' -UseBasicParsing -TimeoutSec 5; if ($response.StatusCode -eq 200) { exit 0 } else { exit 1 } } catch { exit 1 }" >nul 2>&1
    if !errorlevel! equ 0 (
        echo [OK] Module %%M - API available
    ) else (
        echo [ERROR] Module %%M - API unavailable
        exit /b 1
    )
)

echo.
echo 5. Checking production isolation...

REM Check new modules for port 11434 references
set FOUND_REF=0
for %%F in (handoff_policy.py handoff_executor.py device_sampler.py cost_calculator.py video_workflow.py policy_evaluator.py shadow_mode.py version_manager.py monitoring_alerts.py) do (
    if exist "console\%%F" (
        findstr /C:"11434" "console\%%F" >nul 2>&1
        if !errorlevel! equ 0 (
            echo [ERROR] Found port 11434 reference in %%F
            set FOUND_REF=1
        )
    )
)

if %FOUND_REF% equ 0 (
    echo [OK] No port 11434 references in new modules
) else (
    exit /b 1
)

if exist "tmp\console-test\console.db" (
    echo [OK] Test database exists independently
) else (
    echo [!] Test database missing - run tests first
)

echo.
echo 6. Running full test suite...

python test_v21_modules.py > test_output.log 2>&1
if %errorlevel% equ 0 (
    echo [OK] All unit tests passed
    echo    Output saved to: test_output.log
) else (
    echo [ERROR] Unit tests failed - see test_output.log
    exit /b 1
)

python test_e2e_v21.py > e2e_test_output.log 2>&1
if %errorlevel% equ 0 (
    echo [OK] E2E tests passed
    echo    Output saved to: e2e_test_output.log
) else (
    echo [ERROR] E2E tests failed - see e2e_test_output.log
    exit /b 1
)

echo.
echo =========================================
echo [OK] All verification passed!
echo =========================================
echo.
echo v2.1 implementation status:
echo   - 9 modules implemented
echo   - 20 API endpoints available
echo   - Production environment unaffected
echo   - All tests passed
echo.
echo Documentation:
echo   - V21_IMPLEMENTATION_SUMMARY.md
echo   - V21_QUICK_START.md
echo   - V21_FINAL_STATUS.md
echo   - V21_PRODUCTION_IMPACT_ASSESSMENT.md
echo.

endlocal
