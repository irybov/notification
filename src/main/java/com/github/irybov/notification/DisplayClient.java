package com.github.irybov.notification;

import java.util.Map;

import io.micronaut.http.MediaType;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Post;
import io.micronaut.http.client.annotation.Client;

@Client("${external.service.url}")
public interface DisplayClient {

    @Post(uri = "/display", processes = MediaType.APPLICATION_JSON)
    void send(@Body Map<Integer, Double> payload);
}
