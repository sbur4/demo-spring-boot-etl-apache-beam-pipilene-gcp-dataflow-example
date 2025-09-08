package com.epam.collections;

import com.epam.transforms.logging.LogElementDoFn;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.ParDo;

import java.util.Arrays;
import java.util.List;

public class CreatingInMemoryCollection {

    public static void main(String[] args) {
        final List<String> lines = Arrays.asList(
                "To be, or not to be: that is the question: ",
                "Whether 'tis nobler in the mind to suffer ",
                "The slings and arrows of outrageous fortune, ",
                "Or to take arms against a sea of troubles, ");

        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        pipeline
                .apply(Create.of(lines)).setCoder(StringUtf8Coder.of())
                .apply(ParDo.of(new LogElementDoFn<>()));

        pipeline.run().waitUntilFinish();
    }
}
