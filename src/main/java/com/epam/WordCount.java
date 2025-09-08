package com.epam;

import com.epam.transforms.logging.LogElementTransform;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.values.KV;

import java.util.List;

import static org.apache.beam.sdk.values.TypeDescriptors.integers;
import static org.apache.beam.sdk.values.TypeDescriptors.kvs;
import static org.apache.beam.sdk.values.TypeDescriptors.strings;

public class WordCount {

    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);
        List<String> words = List.of("a", "b", "abd", "adasd");

        pipeline
                .apply("Initialization of pipeline", Create.of(words))
                .apply(MapElements
                        .into(kvs(integers(), strings()))
                        .via((SerializableFunction<String, KV<Integer, String>>)
                                input -> KV.of(input.length(), input)))
                .apply(GroupByKey.create())

                .apply(LogElementTransform.create());


        pipeline.run().waitUntilFinish();
    }

    private static class KeyingWithLength extends DoFn<String, KV<Integer, String>> {

        @ProcessElement
        public void procees(@Element String element, OutputReceiver<KV<Integer, String>> receiver) {
            KV<Integer, String> value = KV.of(element.length(), element);
            receiver.output(value);
        }
    }
}
