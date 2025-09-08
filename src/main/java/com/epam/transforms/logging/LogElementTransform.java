package com.epam.transforms.logging;

import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;

public class LogElementTransform<I> extends PTransform<PCollection<I>, PCollection<I>> {

    public static <I> LogElementTransform create() {
        return new LogElementTransform<I>();
    }

    @Override
    public PCollection<I> expand(PCollection<I> input) {
        return input.apply(ParDo.of(new LogElementDoFn<>()));
    }
}