@echo off
setlocal
set "BUN_EXE=%FREEBUFF_BUN%"
if not defined BUN_EXE set "BUN_EXE=%LOCALAPPDATA%\Programs\@codebufffreebuff-desktop\resources\bun\bun.exe"
if not exist "%BUN_EXE%" set "BUN_EXE=bun"
"%BUN_EXE%" run "%~dp0StumbleArena.ts"
pause
