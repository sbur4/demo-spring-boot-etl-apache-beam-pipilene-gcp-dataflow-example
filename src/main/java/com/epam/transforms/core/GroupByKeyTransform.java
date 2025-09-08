package com.epam.transforms.core;

import com.epam.transforms.logging.LogElementTransform;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.FlatMapElements;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.values.KV;

import java.util.Arrays;

import static org.apache.beam.sdk.values.TypeDescriptors.integers;
import static org.apache.beam.sdk.values.TypeDescriptors.kvs;
import static org.apache.beam.sdk.values.TypeDescriptors.strings;

/**
 * GroupByKey is a Beam transform for processing collections of key/value pairs.
 * It’s a parallel reduction operation, analogous to the Shuffle phase of a Map/Shuffle/Reduce-style algorithm.
 */
public class GroupByKeyTransform {
    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).withValidation().create();
        Pipeline pipeline = Pipeline.create(options);
        pipeline
                // could be a link to google cloud storage gs://<bucket>/<file>
                .apply(TextIO.read().from("data/sample.txt"))
                .apply(FlatMapElements.into(strings())
                        .via((SerializableFunction<String, Iterable<String>>)
                                input -> Arrays.asList(input.split(" ")))
                )
                .apply(MapElements
                        .into(kvs(integers(), strings()))
                        .via((SerializableFunction<String, KV<Integer, String>>)
                                input -> KV.of(input.length(), input)))
                .apply(GroupByKey.create())
                .apply(LogElementTransform.create());
        pipeline.run().waitUntilFinish();
    }
}
