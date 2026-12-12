# Windows environment for local PySpark. Dot-source it in each new terminal:
#   . .\scripts\setup_env.ps1
# Sets variables for THIS terminal session only. Nothing is changed system-wide.
# Defaults match the tested machine; override any of them by setting the variable
# before dot-sourcing (for example: $env:FSA_JAVA_HOME = "E:\jdk-17").
#
# Why: Spark is a Java program and PySpark drives it from Python. On Windows it must
# be told where Java is, which Python to run workers with, where to put temp files,
# and where winutils.exe is (needed to write Parquet).

$ProjectRoot = Split-Path -Parent $PSScriptRoot
$VenvPython  = Join-Path $ProjectRoot ".venv\Scripts\python.exe"

function Use-Default($value, $default) { if ($value) { $value } else { $default } }

# Java 17 (PySpark 4.0 needs Java 17 or 21).
$env:JAVA_HOME = (Use-Default $env:FSA_JAVA_HOME "D:\Tools\Java\jdk-17.0.21.1+2").TrimEnd('\')
if (-not (Test-Path (Join-Path $env:JAVA_HOME "bin\java.exe"))) {
    Write-Warning "java.exe not found under $env:JAVA_HOME. Set `$env:FSA_JAVA_HOME to your JDK 17 folder."
}
if ($env:PATH -notlike "*$($env:JAVA_HOME)\bin*") { $env:PATH = "$($env:JAVA_HOME)\bin;$env:PATH" }

# Hadoop helpers (winutils.exe, hadoop.dll) built from Apache Hadoop 3.4.1 source.
$env:HADOOP_HOME = (Use-Default $env:FSA_HADOOP_HOME "D:\Tools\hadoop-3.4.1").TrimEnd('\')
if (Test-Path (Join-Path $env:HADOOP_HOME "bin\winutils.exe")) {
    if ($env:PATH -notlike "*$($env:HADOOP_HOME)\bin*") { $env:PATH = "$($env:HADOOP_HOME)\bin;$env:PATH" }
} else {
    Write-Warning "winutils.exe not found in $env:HADOOP_HOME\bin. Spark can read, but writing Parquet will fail."
}

# Spark workers must use the venv Python (avoids "Python worker failed to connect back").
$env:PYSPARK_PYTHON        = $VenvPython
$env:PYSPARK_DRIVER_PYTHON = $VenvPython

# Spark temp/shuffle files on D: (a path without spaces).
$env:SPARK_LOCAL_DIRS = Use-Default $env:SPARK_LOCAL_DIRS "D:\spark-temp"
New-Item -ItemType Directory -Force $env:SPARK_LOCAL_DIRS | Out-Null

# Laptop-sized Spark settings, read by src/utils.py:get_spark().
$env:FSA_DRIVER_MEMORY      = Use-Default $env:FSA_DRIVER_MEMORY "4g"
$env:FSA_SHUFFLE_PARTITIONS = Use-Default $env:FSA_SHUFFLE_PARTITIONS "8"
Remove-Item Env:PYSPARK_SUBMIT_ARGS -ErrorAction SilentlyContinue

# Antivirus HTTPS scanning (e.g. Avast) can break downloads with CERTIFICATE_VERIFY_FAILED.
# If scripts\make_ca_bundle.py has been run, use its bundle. Certificate checks stay ON.
$CaBundle = Join-Path $ProjectRoot ".certs\ca-bundle.pem"
if (Test-Path $CaBundle) { $env:REQUESTS_CA_BUNDLE = $CaBundle }

Write-Host "JAVA_HOME        = $env:JAVA_HOME"
Write-Host "HADOOP_HOME      = $env:HADOOP_HOME"
Write-Host "PYSPARK_PYTHON   = $env:PYSPARK_PYTHON"
Write-Host "SPARK_LOCAL_DIRS = $env:SPARK_LOCAL_DIRS"
Write-Host "Driver memory    = $env:FSA_DRIVER_MEMORY"
