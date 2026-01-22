#!/bin/bash

# Loop through RUN_ID from 1 to 10
for RUN_ID in {1..10}; do
    echo "Running RUN_ID=$RUN_ID"
    
    export RUN_ID
    
    # go test --bench=Benchmark_SignatureVerify -run=^$ -benchmem ./ -benchtime=50x
    RUN_ID=$RUN_ID go test --tags=trace -bench=Benchmark_MultiAck -run=^$  ./ -benchmem -benchtime=50x
    RUN_ID=$RUN_ID go test --tags=trace -bench=Benchmark_ClientSubscribeExistingTopic -run=^$  ./ -benchmem -benchtime=50x
    RUN_ID=$RUN_ID go test --tags=trace -bench=Benchmark_ProveMembership -run=^$  ./ -benchmem -benchtime=50x
    
    echo "Completed run $RUN_ID"
    echo ""
done

echo "All runs completed"