@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo 啟動離線區網伺服器...
py -3 server.py 2>nul || python server.py
pause
