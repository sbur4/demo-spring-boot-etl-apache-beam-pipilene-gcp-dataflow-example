package com.epam.collections;

import com.epam.transforms.logging.LogElementDoFn;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.ParDo;

public class ReadingFromExternalSource {

    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).withValidation().create();
        Pipeline pipeline = Pipeline.create(options);
        pipeline
                // could be a link to google cloud storage gs://<bucket>/<file>
                .apply(TextIO.read().from("data/sample.txt"))
                .apply(ParDo.of(new LogElementDoFn<>()));
        pipeline.run().waitUntilFinish();
    }
}
