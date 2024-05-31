CIRCUIT_DIR=$1
DATA_DIR=$2
POP_NAME=$3
SCRIPTDIR=$(dirname $BASH_SOURCE[0])

cp $SCRIPTDIR/run_psp.sbatch $CIRCUIT_DIR/psp-calibration
cp $SCRIPTDIR/launch_psp.bash $CIRCUIT_DIR/psp-calibration

cd $CIRCUIT_DIR/psp-calibration

module purge
module load unstable neurodamus-neocortex
rm -r .venv
python -m venv .venv
source .venv/bin/activate
pip install /gpfs/bbp.cscs.ch/project/proj148/home/dictus/psp-validation/


echo $(ls $DATA_DIR/pathways/*)
for pathway in $DATA_DIR/pathways/*/*.yaml
do
    echo $pathway
    sbatch -W -J $(basename $pathway) --output "psp-%x.out" run_psp.sbatch -c $CIRCUIT_DIR/psp-calibration/simulation_config.json -t $DATA_DIR/targets.yaml -n40 -r20 --dump-traces --dump-amplitudes -o output --jobs 5 $pathway -e $POP_NAME &
    pids[${i}]=$!
done
wait



# until the module is fixed
#rm output/L6_BPC-L6_TPC.summary.yaml
#rm output/L6_NPC-L6_IPC.summary.yaml

psp summary output/*summary.yaml --with-scaling --style jira > summary_table.txt
psp plot -o output/ output/*traces.h5 

