import imp
from setuptools import setup, find_packages

VERSION = imp.load_source("", "circuits/version.py").VERSION

with open("README.rst", encoding="utf-8") as f:
    README = f.read()

setup(
    name="circuits-team-workflow",
    author="bbp",
    version=VERSION,
    long_description=README,
    long_description_content_type="text/x-rst",
    description="luigi workflow for the full circuit pipeline.",
    license="MIT",
    python_requires=">=3.6",
    url="https://bbpteam.epfl.ch/documentation/projects/circuits-team-workflow/latest/index.html",
    install_requires=[
        "luigi",
        "nexusforge",
        'numpy',
        'pyyaml',
        'voxcell',
        'circuit-build==5.2.0',
        'bluepysnap',
        'emodel-generalization',
        'bbp-workflow-cli',
        'pyminicli',
        'bluebrain-models'
        'bluepy-configfile',
        'projectionizer>=3.0.0.dev0',
        'psp-validation>=0.5.1.dev1'
    ],
    extras_require={"docs": ["sphinx", "sphinx-bluebrain-theme"]},
    project_urls={
        "Tracker": "https://bbpteam.epfl.ch/project/issues/browse/MMBVISCX-19",
        "Source": "https://bbpgitlab.epfl.ch/circuits/circuits-team-workflow",
    },
    packages=find_packages(),
    include_package_data=True,
    classifiers=[
        "Development Status :: Pre-Alpha",
        "Programming Language :: Python",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
    ],
)
