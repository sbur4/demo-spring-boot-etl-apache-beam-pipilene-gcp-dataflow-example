package com.epam.options;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;

public class CreationPipelineFromArguments {

    public static void main(String[] args) {
        // This interprets command-line arguments that follow the format: --<option>=<value>
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).withValidation().create();
        Pipeline pipeline = Pipeline.create(options);
        pipeline.run().waitUntilFinish();
    }
}
