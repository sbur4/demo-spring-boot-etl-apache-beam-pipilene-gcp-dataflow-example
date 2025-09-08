package com.epam.options;

import lombok.extern.slf4j.Slf4j;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;

@Slf4j
public class UsingCustomPipelineOptions {

    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).withValidation().create();
        CustomPipelineOptions customPipelineOptions = options.as(CustomPipelineOptions.class);
        log.info("default input file name {}", customPipelineOptions.getInputFileName());
        Pipeline pipeline = Pipeline.create(customPipelineOptions);
        pipeline.run().waitUntilFinish();
    }
}
