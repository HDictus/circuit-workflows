SCRIPTDIR=$(dirname $BASH_SOURCE[0])

MTYPES=("L1_DAC" "L1_HAC" "L1_LAC" "L1_NGC-DA" "L1_NGC-SA" "L1_SAC" "L23_BP" "L23_BTC" "L23_CHC" "L23_DBC" "L23_LBC" "L23_MC" "L23_NBC" "L23_SBC" "L2_IPC" "L2_TPC:A" "L2_TPC:B" "L23_NGC" "L3_TPC:A" "L3_TPC:C" "L4_BP" "L4_BTC" "L4_CHC" "L4_DBC" "L4_LBC" "L4_MC" "L4_NBC" "L4_NGC" "L4_SBC" "L4_SSC" "L4_TPC" "L4_UPC" "L5_BP" "L5_BTC" "L5_CHC" "L5_DBC" "L5_LBC" "L5_MC" "L5_NBC" "L5_NGC" "L5_SBC" "L5_TPC:A" "L5_TPC:B" "L5_TPC:C" "L5_UPC" "L6_BP" "L6_BPC" "L6_BTC" "L6_CHC" "L6_DBC" "L6_HPC" "L6_IPC" "L6_LBC" "L6_MC" "L6_NBC" "L6_NGC" "L6_SBC" "L6_TPC:A" "L6_TPC:C" "L6_UPC")

CIRCUIT=$1
STRUCT=$1
CORR=$3
POP=$4
OUTPUT=$5

mkdir $OUTPUT/../logs
for PRE in "${MTYPES[@]}"
do
    for POST in "${MTYPES[@]}"
    do
        echo $PRE $POST
        if [ ! -f $OUTPUT/parquet/$PRE-$POST.parquet ]; then
            sbatch $SCRIPTDIR/run_pathway.bash $SCRIPTDIR/../scripts/run_pathway_rewiring.py $CIRCUIT $STRUCT $CORR $POP $PRE $POST $OUTPUT/parquet/$PRE-$POST.parquet
        fi
    done
done
wait
