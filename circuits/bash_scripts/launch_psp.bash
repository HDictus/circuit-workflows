CIRCUIT_DIR=$1
DATA_DIR=$2
SCRIPTDIR=$(dirname $BASH_SOURCE[0])
mkdir $CIRCUIT_DIR/psp-calibration
cp $SCRIPTDIR/run_psp.sbatch $CIRCUIT_DIR/psp-calibration

cd $CIRCUIT_DIR/psp-calibration

echo $(ls $DATA_DIR/pathways/*)
for pathway in $DATA_DIR/pathways/*/*.yaml
do
    echo $pathway
    sbatch -W -J $(basename $pathway) --output "psp-%x.out" run_psp.sbatch -c $CIRCUIT_DIR/CircuitConfig -t $DATA_DIR/targets.yaml -n40 -r20 --dump-traces --dump-amplitudes -o output --jobs 5 $pathway &
    pids[${i}]=$!
done
wait

module load archive/2023-06 psp-validation

# until the module is fixed
#rm output/L6_BPC-L6_TPC.summary.yaml
#rm output/L6_NPC-L6_IPC.summary.yaml

psp summary output/*summary.yaml --with-scaling --style jira > summary_table.txt
psp plot -o output/ output/*traces.h5 

