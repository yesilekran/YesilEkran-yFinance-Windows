@echo off
setlocal
cd /d "%~dp0"
echo YeşilEkran-yFinance derleniyor (PyInstaller)...
python -m pip install -r requirements.txt
if errorlevel 1 goto :err
python -m PyInstaller --noconfirm --clean YesilEkran.spec
if errorlevel 1 goto :err
echo.
echo Hazir: dist\YesilEkran-yFinance.exe
goto :end
:err
echo HATA: derleme basarisiz.
:end
pause
