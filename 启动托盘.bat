@echo off
chcp 65001 >nul
title LLM API Pool 托盘
cd /d "%~dp0"

echo ============================================
echo  LLM API Pool - 系统托盘控制器
echo  启动后托盘常驻（字母 L 图标），右键菜单
echo  可开关机自启、重启服务、打开管理面板
echo ============================================
echo.

where pythonw >nul 2>nul
if errorlevel 1 (
    echo [提示] 未找到 pythonw，使用 python 启动（可能有控制台窗口）
    python tray.py
) else (
    start "" pythonw tray.py
)
echo 托盘已启动，可在右下角系统托盘找到图标。
timeout /t 3 >nul
