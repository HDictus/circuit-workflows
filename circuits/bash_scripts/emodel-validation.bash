#!/bin/bash -l
#SBATCH --ntasks=1000
#SBATCH --time=2:00:00
#SBATCH --mem=0
#SBATCH --partition=prod      # Submit to the production 'partition'
#SBATCH --constraint=cpu

#SBATCH --job-name=validate

module load unstable py-mpi4py
module unload python

CIRCUIT_DIR=$1
POP_NAME=$2
cd $CIRCUIT_DIR
#--input-path circuit.test_adapted.h5 \
srun \
emodel-generalisation -v evaluate \
    --input-path auxiliary/circuit.adapt_emodels.h5 \
    --morphology-path morphologies/$POP_NAME \
    --n-cells-per-emodel 100 \
    --config-path bioname/emodels/config \
    --final-path bioname/emodels/config/final.json \
    --with-model-management \
    --parallel-lib dask_dataframe
#    --parallel-lib multiprocessing
#   --final-path /gpfs/bbp.cscs.ch/project/proj148/home/arnaudon/emodel_release/config/final.json \
