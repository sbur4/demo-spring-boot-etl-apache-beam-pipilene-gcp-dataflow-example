package com.epam.transforms.core;

import com.epam.transforms.logging.LogElementDoFn;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.ParDo;

import java.util.Arrays;
import java.util.List;

/**
 * ParDo is a Beam transform for generic parallel processing, which applying provided function to each element
 * of collection. Function may produce zero, one, or many elements
 */
public class ParDoTransform {
    public static void main(String[] args) {
        final List<String> lines = Arrays.asList(
                "To be, or not to be: that is the question: ",
                "Whether 'tis nobler in the mind to suffer ");

        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        pipeline
                .apply(Create.of(lines)).setCoder(StringUtf8Coder.of())
                .apply(ParDo.of(new LogElementDoFn<>())); // we're using our LogLine function here

        pipeline.run().waitUntilFinish();
    }
}
