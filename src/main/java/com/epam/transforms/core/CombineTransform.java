package com.epam.transforms.core;

import com.epam.transforms.logging.LogElementTransform;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Sum;

import java.util.List;

public class CombineTransform {
    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).withValidation().create();
        Pipeline pipeline = Pipeline.create(options);

        pipeline.apply(Create.of(List.of(1, 2, 3, 4, 5)))
                .apply(Combine.globally(Sum.ofIntegers()))
                .apply(LogElementTransform.create());
        pipeline.run().waitUntilFinish();
    }
}
