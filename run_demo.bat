@echo off
setlocal
cd /d "%~dp0"
title AirScope - Live Apache Spark demo
echo ==========================================================
echo   AirScope India - LIVE Apache Spark demo
echo ==========================================================

rem ---- 1. Python -------------------------------------------------------------
where python >nul 2>nul
if errorlevel 1 goto :nopython

rem ---- 2. Java 17 or newer (Spark needs it) ---------------------------------
set "JOK="
java -version 2>&1 | findstr /r /c:"version \"1[7-9]" /c:"version \"2[0-9]" >nul && set "JOK=1"
if defined JOK goto :javaok
for /d %%d in ("%ProgramFiles%\Eclipse Adoptium\jdk-2*" "%ProgramFiles%\Eclipse Adoptium\jdk-17*" "%ProgramFiles%\Java\jdk-2*" "%ProgramFiles%\Java\jdk-17*") do set "JDK=%%~d"
if not defined JDK goto :installjava
goto :setjava

:installjava
echo.
echo Java 17 not found - installing Eclipse Temurin 17 with winget. Click Yes if Windows asks.
winget install -e --id EclipseAdoptium.Temurin.17.JDK --accept-package-agreements --accept-source-agreements
for /d %%d in ("%ProgramFiles%\Eclipse Adoptium\jdk-17*") do set "JDK=%%~d"
if not defined JDK goto :nojava

:setjava
set "JAVA_HOME=%JDK%"
set "PATH=%JDK%\bin;%PATH%"

:javaok
java -version 2>&1 | findstr /i "version"

rem ---- 3. PySpark --------------------------------------------------------------
echo.
echo Checking PySpark...
python -c "import pyspark" >nul 2>nul
if errorlevel 1 python -m pip install --quiet pyspark
python -c "import pyspark; print('PySpark', pyspark.__version__)"
if errorlevel 1 goto :nopyspark

rem ---- 4. Real CPCB data from Kaggle ------------------------------------------
if exist "data\station_hour.csv" if exist "data\stations.csv" goto :dataok
echo.
echo Downloading the real CPCB dataset from Kaggle (about 76 MB)...
if not exist data mkdir data
curl -L -o data\aq.zip https://www.kaggle.com/api/v1/datasets/download/rohanrao/air-quality-data-in-india
tar -xf data\aq.zip -C data
if not exist "data\station_hour.csv" goto :nodata
:dataok

rem ---- 5. Run Spark --------------------------------------------------------------
set "PYSPARK_PYTHON=python"
set "PYSPARK_DRIVER_PYTHON=python"
echo.
echo Starting Spark. The dashboard opens at http://localhost:4040 ...
python demo_spark.py
goto :end

:nopython
echo Python was not found. Install it from https://www.python.org/downloads/ (tick "Add python.exe to PATH"), then run this again.
goto :end
:nojava
echo Java 17 could not be installed automatically. Install it from https://adoptium.net and run this again.
goto :end
:nopyspark
echo PySpark could not be installed. Run:  python -m pip install pyspark
goto :end
:nodata
echo The dataset download failed. Download it from https://www.kaggle.com/datasets/rohanrao/air-quality-data-in-india
echo and put station_hour.csv and stations.csv in the "data" folder next to this file.
goto :end

:end
echo.
pause
