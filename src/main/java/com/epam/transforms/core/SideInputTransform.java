package com.epam.transforms.core;

import com.epam.transforms.logging.LogElementTransform;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.Max;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;

import static org.apache.beam.sdk.values.TypeDescriptors.integers;

public class SideInputTransform {
    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).withValidation().create();
        Pipeline pipeline = Pipeline.create(options);
        PCollection<String> words = pipeline.apply(Create.of("a", "bb", "abc", "abcd", "dca"));
        PCollection<Integer> wordLengths = words.apply(MapElements.into(integers())
                .via((SerializableFunction<String, Integer>) input -> input == null? 0 : input.length() / 2));

        final PCollectionView<Integer> maxWordLengthCutOffView =
                wordLengths.apply(Max.integersGlobally().asSingletonView());

        PCollection<String> wordsBelowCutOff =
                words.apply(ParDo
                        .of(new DoFn<String, String>() {
                            @ProcessElement
                            public void processElement(@Element String word, OutputReceiver<String> out, ProcessContext processContext) {
                                // In our DoFn, access the side input.
                                int lengthCutOff = processContext.sideInput(maxWordLengthCutOffView);
                                if (word.length() <= lengthCutOff) {
                                    out.output(word);
                                }
                            }
                        }).withSideInputs(maxWordLengthCutOffView)
                );

        wordsBelowCutOff.apply(LogElementTransform.create());
        pipeline.run().waitUntilFinish();
    }
}
