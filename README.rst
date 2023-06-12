Circuits Workflow
=================


This repository stores luigi workflows which chain together several steps:

 - Atlas downloading
 - Circuit building
 - circuit calibration (s2f, psp, Ca/dep scan)
 - model validation


It contains all the data needed for each step and only requires you to specify where to build the circuit and which regions you wish to build.

By centralizing the brain reconstruction process, it should make it easier for the circuits team to continue operating smoothly as we phase SBO processes in.
