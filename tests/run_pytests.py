import subprocess
import os
import sys

# Install package as they are need on the cluster that runs the files
# subprocess.run([sys.executable, "-m", "pip", "install", "pytest"])
# subprocess.run([sys.executable, "-m", "pip", "install", "pytest-mock"])
# %pip install pytest
import pytest

# Run all tests in the connected directory in the remote Databricks workspace.
# Get the path to the directory for this file in the workspace.
dir_root = os.path.dirname(os.path.realpath("tests"))
sys.path.insert(0, dir_root)
# sys.path.append(dir_root)
# Switch to the root directory.
os.chdir(dir_root)

# Skip writing .pyc files to the bytecode cache on the cluster.
sys.dont_write_bytecode = True
# retcode = pytest.main(sys.argv[1:])

print(os.path.realpath("."))
ret_code=pytest.main([".", "-p", "no:cacheprovider","-v", "--maxfail=1", "--disable-warnings", "-q"])

assert ret_code==0, "Pytest failed"