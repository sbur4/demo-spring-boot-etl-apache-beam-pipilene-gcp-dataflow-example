package com.epam.transforms.logging;

import lombok.extern.slf4j.Slf4j;
import org.apache.beam.sdk.transforms.DoFn;

@Slf4j
public class LogElementDoFn<I> extends DoFn<I, I> {

    @ProcessElement
    public void process(@Element I element, OutputReceiver<I> outputReceiver) {
        log.info("element: '{}'", element);
        outputReceiver.output(element);
    }
}
