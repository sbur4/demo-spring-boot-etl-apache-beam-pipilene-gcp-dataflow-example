package com.epam.options;

import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;

public interface CustomPipelineOptions extends PipelineOptions {

    @Description("The name of the input file for the pipeline")
    @Default.String("./some.txt")
    String getInputFileName();

    void setInputFileName(String value);
}
