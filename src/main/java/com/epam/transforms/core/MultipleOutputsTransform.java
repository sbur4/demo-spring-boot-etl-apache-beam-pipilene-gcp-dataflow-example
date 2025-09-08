package com.epam.transforms.core;

import com.epam.transforms.logging.LogElementTransform;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;

public class MultipleOutputsTransform {
    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).withValidation().create();
        Pipeline pipeline = Pipeline.create(options);
        PCollection<String> words = pipeline.apply(Create.of("a", "bb", "abc", "afsdf", "dca"));
        final int wordLengthCutOff = 3;
        final TupleTag<String> wordsBelowCutOffTag = new TupleTag<>() {
        };
        final TupleTag<Integer> wordLengthsAboveCutOffTag = new TupleTag<>() {
        };

        PCollectionTuple results =
                words.apply(ParDo
                        .of(new DoFn<String, String>() {
                            @ProcessElement
                            public void processElement(@Element String word, MultiOutputReceiver out) {
                                if (word.length() <= wordLengthCutOff) {
                                    out.get(wordsBelowCutOffTag).output(word);
                                } else {
                                    out.get(wordLengthsAboveCutOffTag).output(word.length());
                                }
                            }
                        })
                        .withOutputTags(wordsBelowCutOffTag, TupleTagList.of(wordLengthsAboveCutOffTag)));
        results.get(wordLengthsAboveCutOffTag).apply(LogElementTransform.create());
        pipeline.run().waitUntilFinish();
    }
}
