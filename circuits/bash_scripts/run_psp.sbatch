#!/bin/sh

#SBATCH --job-name="psp"
#SBATCH --output="psp-%j.out"
#SBATCH --time=4:00:00
#SBATCH --mem=64G
#SBATCH --partition=prod
#SBATCH --account=proj64
#SBATCH --nodes=1
#SBATCH --cpus-per-task=16

module purge
module load archive/2023-11
module load neuron psp-validation

#module load neuron
#source psp-env/bin/activate

module load neurodamus-neocortex

CMD="psp -vv run --jobs $SLURM_CPUS_PER_TASK $@"
echo $CMD

srun $CMD
