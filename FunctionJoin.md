`StreamImpl`:

```java
@Override
public <J, U> TStream<J> join(TWindow<U,?> window,
        BiFunction<T, List<U>, J> joiner) {

    Type tupleType = TypeDiscoverer.determineStreamTypeFromFunctionArg(BiFunction.class, 2, joiner);

    return ((WindowDefinition<U,?>) window).joinInternal(this, null, joiner, tupleType);
}
```

`WindowDefinition`

```java
public <J, U> TStream<J> joinInternal(TStream<U> xstream,
        Function<? super U, ? extends K> xstreamKey,
        BiFunction<U, List<T>, J> joiner, java.lang.reflect.Type tupleType) {

    String opName = LogicUtils.functionName(joiner);
    if (opName.isEmpty()) {
        opName = TypeDiscoverer.getTupleName(getTupleType()) + "Join";
    }

    Map<String, Object> params = getOperatorParams();
    if (isKeyed() && xstreamKey != null) {

        params.put(FunctionJoin.JOIN_KEY_GETTER_PARAM, ObjectUtils.serializeLogic(xstreamKey));
    }

    // this pointer is only used for getting the GraphBuilder instance
    // The joiner is serialized into a parameter, and then put into params
    BOperatorInvocation joinOp = JavaFunctional.addFunctionalOperator(this,
            opName, FunctionJoin.class, joiner, params);

    SourceInfo.setSourceInfo(joinOp, WindowDefinition.class);

    // It eventually calls TStream.connectTo(joinOp, true, null),
    // connecting the window stream to port 0
    @SuppressWarnings("unused")
    BInputPort input0 = addInput(joinOp, Policy.COUNT, Integer.MAX_VALUE, (TimeUnit) null);

    // connect the main stream to port 1
    @SuppressWarnings("unused")
    BInputPort input1 = xstream.connectTo(joinOp, true, null);

    return JavaFunctional.addJavaOutput(this, joinOp, tupleType);

}
```

Then, in the `FunctionJoin`, tuples from all input ports flow through the `process` method. We can use `StreamingInput.getPortNumber()` to check which port the tuple is from.

```java
@Override
void createWindowListener(StreamWindow<Tuple> window)
        throws Exception {
    if (window.isPartitioned()) {
        Function<Object,Object> joinKeyGetter = getLogicObject(getJoinKeyGetter());
        joiner = new PartitionedSlidingJoin<Object, Object, Object>(
                this, window, joinKeyGetter);
    } else {
        joiner = new SlidingJoin<Object, Object, Object>(this, window);
    }
}

/**
 * Windowed tuples arrive on port 0 and thus handled by the window listener
 * Lookup tuples arrive on port 1
 */
@Override
public void process(StreamingInput<Tuple> stream, Tuple splTuple)
        throws Exception {

    if (stream.getPortNumber() == 1)
        joiner.port1Join(splTuple);
}
```
