package com.epam.transforms.core;

import com.epam.transforms.logging.LogElementTransform;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Partition;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;

public class PartitionTransform {
    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).withValidation().create();
        Pipeline pipeline = Pipeline.create(options);

        PCollection<Integer> integers = pipeline.apply(Create.of(1, 2, 3, 4, 5, 6));
        PCollectionList<Integer> integerPartition = integers.apply(Partition.of(
                2, (Partition.PartitionFn<Integer>)
                        (elem, numPartitions) -> elem % numPartitions));
        PCollection<Integer> evenIntegers = integerPartition.get(0);
        evenIntegers.apply(LogElementTransform.create());

        pipeline.run().waitUntilFinish();
    }
}
