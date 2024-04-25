#!/bin/bash
#SBATCH --job-name=projections
#SBATCH --nodes=1
#SBATCH --time=24:00:00  # expected time + some safe margin

#SBATCH --ntasks-per-node=1
#SBATCH --mem=0
#SBATCH --partition=prod
#SBATCH --exclusive
#SBATCH --output=projections_%j.log
#SBATCH --wait

# Specify virtual environment, config and output directory
CONFIG=$1
OUTDIR=$2

# Number of processes in parallel functions (OOM Error -> use less cores)
PARALLEL_COUNT=32
# module load unstable spatial-index
projectionizer create-projections -c $CONFIG -o $OUTDIR # --resume 

