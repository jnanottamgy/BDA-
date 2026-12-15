@echo off
setlocal EnableExtensions
cd /d "%~dp0"
title AirScope - Live Apache Spark demo
echo ==========================================================
echo   AirScope India - LIVE Apache Spark demo
echo   KEEP THIS WINDOW OPEN - closing it stops Spark
echo ==========================================================

if not exist "%~dp0demo_spark.py" (
  echo.
  echo  ERROR: demo_spark.py is not next to this file.
  echo  Right-click the zip, choose "Extract All", open the extracted folder
  echo  and double-click run_demo.bat from THERE.
  goto :end
)

rem ---- 1. A real Python 3.9+  (skips the fake Microsoft Store "python") -------
set "PY="
python -c "import sys; sys.exit(0 if sys.version_info>=(3,9) else 1)" >nul 2>nul && set "PY=python"
if not defined PY for %%v in (3.12 3.11 3.13 3.10 3) do if not defined PY py -%%v -c "import sys; sys.exit(0 if sys.version_info>=(3,9) else 1)" >nul 2>nul && set "PY=py -%%v"
if not defined PY (
  echo Python not found - installing Python 3.12 with winget. Click Yes if Windows asks.
  winget install -e --id Python.Python.3.12 --scope user --accept-package-agreements --accept-source-agreements
  if exist "%LocalAppData%\Programs\Python\Python312\python.exe" set "PY="%LocalAppData%\Programs\Python\Python312\python.exe""
)
if not defined PY goto :nopython
echo Python:
%PY% --version

rem ---- 2. Java 17 or 21 ONLY (Spark 4 crashes on Java 8/11 and on Java 22+) ---
set "JDK="
if defined JAVA_HOME if exist "%JAVA_HOME%\bin\java.exe" call :tryjdk "%JAVA_HOME%"
if not defined JDK for /f "tokens=2 delims==" %%h in ('java -XshowSettings:properties -version 2^>^&1 ^| findstr /c:"java.home"') do if not defined JDK call :tryjdk "%%h"
if not defined JDK for /d %%d in ("%~dp0tools\jdk*" "%ProgramFiles%\Eclipse Adoptium\jdk-21*" "%ProgramFiles%\Eclipse Adoptium\jdk-17*" "%ProgramFiles%\Java\jdk-21*" "%ProgramFiles%\Java\jdk-17*" "%ProgramFiles%\Microsoft\jdk-21*" "%ProgramFiles%\Microsoft\jdk-17*" "%ProgramFiles%\Zulu\zulu-21*" "%ProgramFiles%\Zulu\zulu-17*") do if not defined JDK call :tryjdk "%%~d"
if not defined JDK (
  echo.
  echo Java 17 not found - downloading a portable Java 17 into this folder ^(about 190 MB, one time only^)...
  if not exist tools mkdir tools
  curl -L --fail -o tools\jdk17.zip "https://api.adoptium.net/v3/binary/latest/17/ga/windows/x64/jdk/hotspot/normal/eclipse?project=jdk"
  if exist tools\jdk17.zip tar -xf tools\jdk17.zip -C tools
  for /d %%d in ("%~dp0tools\jdk*") do if not defined JDK call :tryjdk "%%~d"
)
if not defined JDK (
  echo Portable download failed - trying winget...
  winget install -e --id EclipseAdoptium.Temurin.17.JDK --accept-package-agreements --accept-source-agreements
  for /d %%d in ("%ProgramFiles%\Eclipse Adoptium\jdk-17*") do if not defined JDK call :tryjdk "%%~d"
)
if not defined JDK goto :nojava
set "JAVA_HOME=%JDK%"
set "PATH=%JDK%\bin;%PATH%"
echo Java used by Spark: %JAVA_HOME%

rem ---- 3. PySpark --------------------------------------------------------------
echo.
echo Checking PySpark...
%PY% -c "import pyspark" >nul 2>nul
if errorlevel 1 (
  echo Installing PySpark ^(about 430 MB, one time only - please wait^)...
  %PY% -m pip install pyspark
)
%PY% -c "import pyspark; print('PySpark', pyspark.__version__)"
if errorlevel 1 goto :nopyspark

rem ---- 4. Real CPCB data from Kaggle ------------------------------------------
if exist "data\station_hour.csv" if exist "data\stations.csv" goto :dataok
echo.
echo Downloading the real CPCB dataset from Kaggle (about 76 MB)...
if not exist data mkdir data
curl -L --fail -o data\aq.zip "https://www.kaggle.com/api/v1/datasets/download/rohanrao/air-quality-data-in-india"
if exist data\aq.zip tar -xf data\aq.zip -C data
if not exist "data\station_hour.csv" goto :nodata
:dataok

rem ---- 5. Run Spark --------------------------------------------------------------
set "SPARK_LOCAL_IP=127.0.0.1"
set "PYSPARK_PYTHON="
set "PYSPARK_DRIVER_PYTHON="
echo.
echo Starting Spark. The dashboard opens at http://localhost:4040 ...
%PY% demo_spark.py
goto :end

rem ---- helper: accept a JDK folder only if it is Java 17 or 21 ----------------
:tryjdk
set "C=%~1"
if "%C:~0,1%"==" " set "C=%C:~1%"
if not exist "%C%\bin\java.exe" exit /b
"%C%\bin\java.exe" -version 2>&1 | findstr /r /c:"version \"17" /c:"version \"21" >nul && set "JDK=%C%"
exit /b

:nopython
echo.
echo  ERROR: Python was not found. Install it from https://www.python.org/downloads/
echo  (tick "Add python.exe to PATH" on the first screen), then run this again.
goto :end
:nojava
echo.
echo  ERROR: Java 17 could not be installed automatically.
echo  Install "Temurin 17 JDK" from https://adoptium.net/temurin/releases/?version=17 and run this again.
goto :end
:nopyspark
echo.
echo  ERROR: PySpark could not be installed. Run:  %PY% -m pip install pyspark
goto :end
:nodata
echo.
echo  ERROR: The dataset download failed. Download it from
echo  https://www.kaggle.com/datasets/rohanrao/air-quality-data-in-india
echo  and put station_hour.csv and stations.csv in the "data" folder next to this file.
goto :end

:end
echo.
echo If something failed, take a photo of this window.
pause
