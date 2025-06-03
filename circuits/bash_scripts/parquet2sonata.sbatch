#!/bin/bash
#SBATCH --job-name=p2s
#SBATCH --nodes=1
#SBATCH --cpus-per-task=1
#SBATCH --time=10:00
#SBATCH --mem=0
#SBATCH --partition=prod
#SBATCH --output=parquet2sonata%j.log
#SBATCH --wait

SCRIPTDIR=/gpfs/bbp.cscs.ch/project/proj148/home/dictus/circuits-team-workflow/circuits/bash_scripts/

PARQUET_DIR=$1
EDGE_FILE=$2
EPOP=$3
PRE_POP=$4
POST_POP=$5
NUM_PRE=$6
NUM_POST=$7


python $SCRIPTDIR/parquet2sonata.py $PARQUET_DIR $EDGE_FILE $PRE_POP $POST_POP $NUM_PRE $NUM_POST

module purge; module load archive/2024-03 parquet-converters
echo "running parquet converter"
echo $PARQUET_DIR $EDGE_FILE $EPOP
parquet2hdf5 $PARQUET_DIR $EDGE_FILE $EPOP
# python $SCIRPTDIR/parquet2sonata.py "$@"