from setuptools import setup, find_packages

setup(
    name="stream-ml-processor",
    version="0.1.0",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    python_requires=">=3.8",
    install_requires=open("requirements.txt").read().splitlines(),
    extras_require={
        "dev": open("requirements-dev.txt").read().splitlines(),
    },
)
