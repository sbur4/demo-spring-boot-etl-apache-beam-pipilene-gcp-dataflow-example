package com.epam.transforms.core;

import com.epam.transforms.logging.LogElementTransform;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;

public class FlattenTransform {
    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).withValidation().create();
        Pipeline pipeline = Pipeline.create(options);

        PCollection<Integer> integers1 = pipeline.apply(Create.of(1));
        PCollection<Integer> integers2 = pipeline.apply(Create.of(2));
        PCollection<Integer> integers3 = pipeline.apply(Create.of(3));

        PCollectionList.of(integers1).and(integers2).and(integers3)
                .apply(Flatten.pCollections())
                .apply(Combine.globally(Sum.ofIntegers()))
                .apply(LogElementTransform.create());
        pipeline.run().waitUntilFinish();
    }
}
