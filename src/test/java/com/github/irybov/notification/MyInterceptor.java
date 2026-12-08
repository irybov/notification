package com.github.irybov.notification;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import io.micronaut.aop.InterceptorBean;
import io.micronaut.aop.MethodInterceptor;
import io.micronaut.aop.MethodInvocationContext;
import jakarta.inject.Singleton;

@Singleton
@InterceptorBean(InterceptSink.class)
public class MyInterceptor implements MethodInterceptor<Object, Object> {

    private final AtomicReference<String> atomicMessage = new AtomicReference<>();

    @Override
    public Object intercept(MethodInvocationContext<Object, Object> context) {
        Object[] args = context.getParameterValues();
        if (args.length > 0 && args[0] instanceof String payload) {
            atomicMessage.set(payload);
        }
        return context.proceed();
    }

    public AtomicReference<String> getAtomicReference() {
        return atomicMessage;
    }
}
