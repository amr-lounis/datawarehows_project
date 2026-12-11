@echo off
rem Builds dist\dash.exe. A separate environment keeps unused libraries out of the exe.
setlocal
cd /d "%~dp0"

if not exist .venv-build\Scripts\python.exe (
    python -m venv .venv-build || goto :error
)
.venv-build\Scripts\python.exe -m pip install --disable-pip-version-check -q -r requirements.txt pyinstaller==6.22.3 || goto :error
.venv-build\Scripts\python.exe -m PyInstaller --noconfirm --clean dash.spec || goto :error

echo.
for %%F in (dist\dash.exe) do echo Built %%~fF  ^(%%~zF bytes^)
exit /b 0

:error
echo Build failed.
exit /b 1
