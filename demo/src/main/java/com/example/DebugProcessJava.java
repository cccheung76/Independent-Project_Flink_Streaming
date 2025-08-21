package com.example;
import org.apache.flink.api.java.tuple.Tuple;
import org.apache.flink.api.java.tuple.Tuple10;
import org.apache.flink.api.java.tuple.Tuple11;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.api.java.tuple.Tuple6;
import org.apache.flink.api.java.tuple.Tuple7;
import org.apache.flink.api.java.tuple.Tuple8;
import org.apache.flink.api.java.tuple.Tuple9;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.co.CoProcessFunction;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.DefaultRollingPolicy;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.commons.lang3.ObjectUtils.Null;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.util.Collector;

import com.example.DebugProcessJava.join1;
import com.example.DebugProcessJava.join2;
import com.example.DebugProcessJava.join3;
import com.example.DebugProcessJava.join4;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;

import org.apache.flink.api.common.typeinfo.Types; // if you use Types.FLOAT

public class DebugProcessJava {
    
    //----------------------------------------- Env setting-------------------------------------------------------
    // MARK: env setting
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING); 
        env.setParallelism(1);

        // Path
        String pathToFile = "file:///data/merged_events4.txt";
        final FileSource<String> source = FileSource
                .forRecordStreamFormat(new TextLineInputFormat(), new Path(pathToFile))
                .build();
                //.monitorContinuously(Duration.ofSeconds(1))

        // Set data stream
        final DataStream<String> stream = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "file-source");

        DataStream<Tuple3<String, String, String[]>> parsed = stream.map(line -> {
            String[] tokens = line.split("\\|");
            String op = tokens[0];
            String table = tokens[1];
            String[] fields = new String[tokens.length - 2];
            System.arraycopy(tokens, 2, fields, 0, fields.length);
            return Tuple3.of(op, table, fields);
        }, TypeInformation.of(new TypeHint<Tuple3<String, String, String[]>>() {
        }));

    //----------------------------------------- Filter Datastream by each table---------------------------------
     // MARK: Datastream execute 
     
     // ---------------- Filter Each Table ---------------- //
        DataStream<Tuple3<String, String, String[]>> partStream = parsed
                .filter(t -> t.f1.equals("part"));
        DataStream<Tuple3<String, String, String[]>> lineitemStream = parsed
                .filter(t -> t.f1.equals("lineitem"));
        DataStream<Tuple3<String, String, String[]>> partsuppStream = parsed
                .filter(t -> t.f1.equals("partsupp"));
        DataStream<Tuple3<String, String, String[]>> supplierStream = parsed
                .filter(t -> t.f1.equals("supplier"));
        DataStream<Tuple3<String, String, String[]>> nationStream = parsed
                .filter(t -> t.f1.equals("nation"));
        DataStream<Tuple3<String, String, String[]>> ordersStream = parsed
                .filter(t -> t.f1.equals("orders"));

        // ---------------- Apply ProcessFunctions ---------------- //
        // 1. Part
        KeyedStream<Tuple3<String, String, String[]>, Integer> partKeyed = partStream
            .keyBy(new KeySelector<Tuple3<String, String, String[]>, Integer>() {
                @Override
                public Integer getKey(Tuple3<String, String, String[]> t) {
                    try {
                        return Integer.parseInt(t.f2[0]); // partkey
                    } catch (NumberFormatException e) {
                        return -1;
                    }
                }
            });

        DataStream<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> processedPart =
            partKeyed.process(new PartProcessFunction()).name("PartProcessFunction");

        // 2. Partsupp
        KeyedStream<Tuple3<String, String, String[]>, Tuple2<Integer, Integer>> partsuppKeyed = partsuppStream
            .keyBy(new KeySelector<Tuple3<String, String, String[]>, Tuple2<Integer, Integer>>() {
                @Override
                public Tuple2<Integer, Integer> getKey(Tuple3<String, String, String[]> t) {
                    return Tuple2.of(
                        Integer.parseInt(t.f2[0]),
                        Integer.parseInt(t.f2[1])
                    );
                }
            });

        DataStream<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> processedPartsupp =
            partsuppKeyed.process(new PartsuppProcessFunction()).name("PartsuppProcessFunction");

        // 3. Supplier
        KeyedStream<Tuple3<String, String, String[]>, Integer> supplierKeyed = supplierStream
            .keyBy(new KeySelector<Tuple3<String, String, String[]>, Integer>() {
                @Override
                public Integer getKey(Tuple3<String, String, String[]> t) {
                    return Integer.parseInt(t.f2[0]);
                }
            });

        DataStream<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> processedSupplier =
            supplierKeyed.process(new SupplierProcessFunction()).name("SupplierProcessFunction");


        // 4. Lineitem
        KeyedStream<Tuple3<String, String, String[]>, Integer> lineitemKeyed = lineitemStream
            .keyBy(new KeySelector<Tuple3<String, String, String[]>, Integer>() {
                @Override
                public Integer getKey(Tuple3<String, String, String[]> t) {
                    return Integer.parseInt(t.f2[0]);
                }
            });

        DataStream<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> processedLineitem =
            lineitemKeyed.process(new LineitemProcessFunction()).name("LineitemProcessFunction");


        // 5. Nation
        KeyedStream<Tuple3<String, String, String[]>, Integer> nationKeyed = nationStream
            .keyBy(new KeySelector<Tuple3<String, String, String[]>, Integer>() {
                @Override
                public Integer getKey(Tuple3<String, String, String[]> t) {
                    return Integer.parseInt(t.f2[0]);
                }
            });

        DataStream<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> processedNation =
            nationKeyed.process(new NationProcessFunction()).name("NationProcessFunction");


        // 6. Orders
        KeyedStream<Tuple3<String, String, String[]>, Integer> ordersKeyed = ordersStream
            .keyBy(new KeySelector<Tuple3<String, String, String[]>, Integer>() {
                @Override
                public Integer getKey(Tuple3<String, String, String[]> t) {
                    return Integer.parseInt(t.f2[0]);
                }
            });

        DataStream<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> processedOrders =
            ordersKeyed.process(new OrdersProcessFunction()).name("OrdersProcessFunction");


       //----------------------------------------------Join Table -----------------------------------------------------
        // join into one datastream
        // Join 1: Part join Partsupp
        DataStream<Tuple5<String, Integer, Integer, Float, String>> join1 =
            processedPart
                .keyBy(new KeySelector<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>, Integer>() {
                    @Override
                    public Integer getKey(Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String> value) {
                        return value.f2; // partKey
                    }
                })
                .connect(processedPartsupp.keyBy(new KeySelector<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>, Integer>(){
                            @Override
                            public Integer getKey(Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>  value) {
                                return value.f2; // partKey
                            }
                        }))
                .process(new join1()).name("join1 part join partsupp");

        // Join 2: Join 1 join Supplier
        DataStream<Tuple6<String, Integer, Integer, Float, Integer, String>> join2 =
            join1
                .keyBy(new KeySelector<Tuple5<String, Integer, Integer, Float, String>, Integer>() {
                    @Override
                    public Integer getKey(Tuple5<String, Integer, Integer, Float, String> value) {
                        return value.f2; // suppKey
                    }
                })
                .connect(processedSupplier.keyBy(new KeySelector<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>, Integer>() {
                    @Override
                    public Integer getKey(Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String> value) {
                        return value.f3; // suppKey
                    }
                }))
                .process(new join2()).name("join2 join supp");

        // Join 3: Join 2 + Nation
        DataStream<Tuple7<String, Integer, Integer, Float, String, Integer, String>> join3 =
            join2
                .keyBy(new KeySelector<Tuple6<String, Integer, Integer, Float, Integer, String>, Integer>() {
                    @Override
                    public Integer getKey(Tuple6<String, Integer, Integer, Float, Integer, String> value) {
                        return value.f4; // nationKey
                    }
                })
                .connect(processedNation.keyBy(new KeySelector<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>, Integer>() {
                    @Override
                    public Integer getKey(Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String> value) {
                        return value.f7; // nationKey
                    }
                }))
                .process(new join3()).name("join3 join nation");

        // Join 4: Join 3 + Lineitem
        DataStream<Tuple11<String, String, Integer, Integer, Float, Float, Float, Float, Integer, String, Integer>> join4 =
            join3
                .keyBy(new KeySelector<Tuple7<String,Integer,Integer,Float,String,Integer,String>, Tuple2<Integer,Integer>>() {
                    public Tuple2<Integer,Integer> getKey(Tuple7<String,Integer,Integer,Float,String,Integer,String> v) { return Tuple2.of(v.f1, v.f2); } // (partKey, suppKey)
                })
                .connect(processedLineitem.keyBy(new KeySelector<Tuple9<String,String,Integer,Integer,Float,Float,Float,Integer,String>, Tuple2<Integer,Integer>>() {
                    public Tuple2<Integer,Integer> getKey(Tuple9<String,String,Integer,Integer,Float,Float,Float,Integer,String> v) { return Tuple2.of(v.f2, v.f3); } // (partKey, suppKey)
                }))
                .process(new join4()).name("join4 join lineitem"); 


        // Join 5: enriched lineitem (Tuple11) + Orders -> Tuple4(op, nation, year, profit)
        DataStream<Tuple4<String, String, String, Float>> finalJoin =
            join4
                .keyBy(new KeySelector<Tuple11<String,String,Integer,Integer,Float,Float,Float,Float,Integer,String, Integer>, Integer>() {
                    public Integer getKey(Tuple11<String,String,Integer,Integer,Float,Float,Float,Float,Integer,String, Integer> v) { return v.f10; } // orderKey
                })
                .connect(processedOrders.keyBy(new KeySelector<Tuple9<String,String,Integer,Integer,Float,Float,Float,Integer,String>, Integer>() {
                    public Integer getKey(Tuple9<String,String,Integer,Integer,Float,Float,Float,Integer,String> v) { return v.f3; } // orderKey
                }))
                .process(new join5()).name("join5 join order"); 



        // group by year and nation
        KeyedStream<Tuple4<String, String, String, Float>, Tuple2<String, Integer>> keyed =
                        finalJoin.keyBy(new KeySelector<Tuple4<String, String, String, Float>, Tuple2<String, Integer>>() {
                            @Override
                            public Tuple2<String, Integer> getKey(Tuple4<String, String, String, Float> v) {
                                return Tuple2.of(v.f1, Integer.parseInt(v.f2.trim()));
                            }
                        });

        DataStream<Tuple3<String, Integer, Float>> aggregated =
                keyed.process(new ProfitAggregationProcessFunction())
                    .name("delta-aggregation");



        // File sink
        FileSink<String> sink = FileSink
                .forRowFormat(new Path("file:///tmp"), new SimpleStringEncoder<String>("UTF-8"))
                .withRollingPolicy(DefaultRollingPolicy.builder()
                        .build())
                .build();

        // Convert Tuple3 to string before writing
        aggregated
                .map(t -> t.f0 + "," + t.f1 + "," + t.f2)
                .sinkTo(sink)
                .name("txt-file-sink");

/* 
         join1
         .filter(t -> Math.random() > 0.99) 
         .print("sampled join1");
         join2
         .filter(t -> Math.random() > 0.99) 
         .print("sampled join2"); 
         join3
         .filter(t -> Math.random() > 0.999) 
         .print("sampled join3"); 
        join4
         .filter(t -> Math.random() > 0.999) 
         .print("sampled join4");    
        finalJoin
         .filter(t -> Math.random() > 0.99) 
         .print("sampled join5"); 
*/

        // execute
        env.execute("TPC-H Q9 Streaming Join & Aggregation");

    }
    //----------------------------------------- Process Function-------------------------------------------------------
    //  MARK: Table 1: Part
    public static class PartProcessFunction extends KeyedProcessFunction<Integer, Tuple3<String, String, String[]>, Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> {
        @Override
        public void processElement(Tuple3<String, String, String[]> value, Context ctx, Collector<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> out)  throws Exception{
        
            String op = value.f0;
            String[] fields = value.f2;
            int partKey = Integer.parseInt(fields[0]);
            String pName = fields[1];
            // only filter the pName with green
            if (pName.contains("green")) {
                out.collect(Tuple9.of(op, "part", partKey, 0, 0.0f, 0.0f, 0.0f, 0, pName));
            }

        }
        
    }

    //  MARK: Table 2: Part supp
    public static class PartsuppProcessFunction extends KeyedProcessFunction<Tuple2<Integer,Integer>, Tuple3<String, String, String[]>, Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> {
        @Override
        public void processElement(Tuple3<String, String, String[]> value, Context ctx, Collector<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> out) throws Exception {
            String op = value.f0;
            String[] fields = value.f2;
            int partKey = Integer.parseInt(fields[0]);
            int suppKey = Integer.parseInt(fields[1]);
            float supplyCost = Float.parseFloat(fields[3]);

            out.collect(Tuple9.of(op, "partsupp", partKey, suppKey, supplyCost, 0.0f, 0.0f, 0, ""));
        }
    }

    // MARK: Table 3: Supplier
    public static class SupplierProcessFunction extends KeyedProcessFunction<Integer, Tuple3<String, String, String[]>, Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> {
        @Override
        public void processElement(Tuple3<String, String, String[]> value, Context ctx, Collector<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> out) throws Exception {
            String op = value.f0;
            int suppKey = Integer.parseInt(value.f2[0]);
            int nationKey = Integer.parseInt(value.f2[3]);

            out.collect(Tuple9.of(op, "supplier", 0, suppKey, 0.0f, 0.0f, 0.0f, nationKey, ""));
        }
    }

    // MARK: Table 4: Lineitem
    public static class LineitemProcessFunction extends KeyedProcessFunction<Integer, Tuple3<String, String, String[]>, Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> {
        @Override
        public void processElement(Tuple3<String, String, String[]> value, Context ctx, Collector<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> out)  throws Exception {
            String op = value.f0;
            String[] fields = value.f2;
            int partKey = Integer.parseInt(fields[1]);
            int suppKey = Integer.parseInt(fields[2]);
            float extendedPrice = Float.parseFloat(fields[5]);
            float discount = Float.parseFloat(fields[6]);
            float quantity = Float.parseFloat(fields[4]);
            int orderkey = Integer.parseInt(fields[0]);
            out.collect(Tuple9.of(op, "lineitem", partKey, suppKey, extendedPrice, discount, quantity, orderkey, ""));
        }
    }

    // MARK: Table 5: Nation
    public static class NationProcessFunction extends KeyedProcessFunction<Integer, Tuple3<String, String, String[]>, Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> {
        @Override
            public void processElement(Tuple3<String, String, String[]> value, Context ctx, Collector<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> out) throws Exception {
            String op = value.f0;
            int nationKey = Integer.parseInt(value.f2[0]);
            String nationName = value.f2[1];
            out.collect(Tuple9.of(op, "nation", 0, 0, 0.0f, 0.0f, 0.0f, nationKey, nationName));
        }
    }

    // MARK:Table 6: Orders
    public static class OrdersProcessFunction extends KeyedProcessFunction<Integer, Tuple3<String, String, String[]>, Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> {
        @Override
        public void processElement(Tuple3<String, String, String[]> value, Context ctx, Collector<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> out) throws Exception {
            String op = value.f0;
            int orderKey = Integer.parseInt(value.f2[0]);
            String orderDate = value.f2[4];
            int year = Integer.parseInt(orderDate.split("-")[0]);
            out.collect(Tuple9.of(op, "orders", 0, orderKey, 0.0f, 0.0f, 0.0f, year, ""));
        }
    }

    //----------------------------------------- Join Process Function-------------------------------------------------------

    // MARK: JOIN 1 Part + PartSupp
    public static class join1 extends CoProcessFunction<
            Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>, // Part input
            Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>, // PartSupp input
            Tuple5<String, Integer, Integer, Float, String>> { // (op, partKey, suppKey, supplyCost, pName)

        // state, only keep the needed part
        private transient MapState<Integer, Set<Tuple2<Integer, String>>> partState; // partKey -> (partKey, pName)
        private transient MapState<Integer, Set<Tuple3<Integer, Integer, Float>>> partsuppState; // partKey -> (partKey, suppKey, supplyCost)

        private void initStates() throws Exception {
            if (partState == null) {
                partState = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                            "partState",
                            Types.INT,
                            Types.SET(Types.TUPLE(Types.INT, Types.STRING))
                    )
                );
            }
            if (partsuppState == null) {
                partsuppState = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                            "partsuppState",
                            Types.INT,
                            Types.SET(Types.TUPLE(Types.INT, Types.INT, Types.FLOAT))
                    )
                );
            }
        }
        // deal with Part stream
        @Override
        public void processElement1(
                Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String> part,
                Context ctx,
                Collector<Tuple5<String, Integer, Integer, Float, String>> out) throws Exception {

            initStates();
            String op = part.f0;
            int partKey = part.f2;
            String pName = part.f8;

            Set<Tuple2<Integer, String>> partSet = partState.get(partKey);
            if (partSet == null) partSet = new HashSet<>();

            if (op.equals("+")) {
                partSet.add(Tuple2.of(partKey, pName));
                partState.put(partKey, partSet);

                // only join the new part with partsupplier
                Set<Tuple3<Integer, Integer, Float>> suppSet = partsuppState.get(partKey);
                if (suppSet != null) {
                    for (Tuple3<Integer, Integer, Float> s : suppSet) {
                        out.collect(Tuple5.of("+", partKey, s.f1, s.f2, pName));
                    }
                }

            } else if (op.equals("-")) {
                partSet.remove(Tuple2.of(partKey, pName));
                if (partSet.isEmpty()) partState.remove(partKey);
                else partState.put(partKey, partSet);
            }
        }

        // deal with Partsupp stream
        @Override
        public void processElement2(
                Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String> ps,
                Context ctx,
                Collector<Tuple5<String, Integer, Integer, Float, String>> out) throws Exception {

            initStates();
            String op = ps.f0;
            int partKey = ps.f2;
            int suppKey = ps.f3;
            float supplyCost = ps.f4;

            Set<Tuple3<Integer, Integer, Float>> suppSet = partsuppState.get(partKey);
            if (suppSet == null) suppSet = new HashSet<>();

            if (op.equals("+")) {
                suppSet.add(Tuple3.of(partKey, suppKey, supplyCost));
                partsuppState.put(partKey, suppSet);

                // only join new part supp and existing part
                Set<Tuple2<Integer, String>> partSet = partState.get(partKey);
                if (partSet != null) {
                    for (Tuple2<Integer, String> p : partSet) {
                        out.collect(Tuple5.of("+", partKey, suppKey, supplyCost, p.f1));
                    }
                }

            } else if (op.equals("-")) {
                suppSet.remove(Tuple3.of(partKey, suppKey, supplyCost));
                if (suppSet.isEmpty()) partsuppState.remove(partKey);
                else partsuppState.put(partKey, suppSet);
            }
        }
    }



    // MARK: JOIN 2: Partsupp + Supplier
   public static class join2 extends CoProcessFunction<
        Tuple5<String, Integer, Integer, Float, String>,  // partsupp input 
        Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>, // supplier input
        Tuple6<String, Integer, Integer, Float, Integer, String> // output (operation, partKey, suppKey, supplyCost, nationKey, pName)
> {

    private transient MapState<Integer, Set<Tuple5<String, Integer, Integer, Float, String>>> partsuppState; // Key: suppKey
    private transient MapState<Integer, Set<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>>> supplierState; // Key: suppKey

    private void initStates() throws Exception {
        if (partsuppState == null) {
            partsuppState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>(
                    "partsuppState",
                    Types.INT,
                    Types.SET(Types.TUPLE(Types.STRING, Types.INT, Types.INT, Types.FLOAT, Types.STRING))
                )
            );
        }
        if (supplierState == null) {
            supplierState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>(
                    "supplierState",
                    Types.INT,
                    Types.SET(Types.TUPLE(Types.STRING, Types.STRING, Types.INT, Types.INT, Types.FLOAT, Types.FLOAT, Types.FLOAT, Types.INT, Types.STRING))
                )
            );
        }
    }
    // join 1
    @Override
    public void processElement1(
            Tuple5<String, Integer, Integer, Float, String> partsupp,
            Context ctx,
            Collector<Tuple6<String, Integer, Integer, Float, Integer, String>> out) throws Exception {

        initStates();
        String op = partsupp.f0;
        Integer suppKey = partsupp.f2;

        Set<Tuple5<String, Integer, Integer, Float, String>> partsuppSet = partsuppState.get(suppKey);
        if (partsuppSet == null) partsuppSet = new HashSet<>();

        if (op.equals("+")) {
            partsuppSet.add(partsupp);
            partsuppState.put(suppKey, partsuppSet);

            // only join new partsupp and existing supplier
            Set<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> supplierSet = supplierState.get(suppKey);
            if (supplierSet != null) {
                for (Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String> supplier : supplierSet) {
                    out.collect(Tuple6.of(
                            "+",
                            partsupp.f1,       // partKey
                            suppKey,           // suppKey
                            partsupp.f3,       // supplyCost
                            supplier.f7,       // nationKey
                            partsupp.f4        // pName
                    ));
                }
            }

        } else if (op.equals("-")) {
            partsuppSet.remove(partsupp);
            if (partsuppSet.isEmpty()) partsuppState.remove(suppKey);
            else partsuppState.put(suppKey, partsuppSet);
        }
    }

    @Override
    public void processElement2(
            Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String> supplier,
            Context ctx,
            Collector<Tuple6<String, Integer, Integer, Float, Integer, String>> out) throws Exception {

        initStates();
        String op = supplier.f0;
        Integer suppKey = supplier.f3;

        Set<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> supplierSet = supplierState.get(suppKey);
        if (supplierSet == null) supplierSet = new HashSet<>();

        if (op.equals("+")) {
            supplierSet.add(supplier);
            supplierState.put(suppKey, supplierSet);

            // only join new supplier and existing part supp
            Set<Tuple5<String, Integer, Integer, Float, String>> partsuppSet = partsuppState.get(suppKey);
            if (partsuppSet != null) {
                for (Tuple5<String, Integer, Integer, Float, String> ps : partsuppSet) {
                    out.collect(Tuple6.of(
                            "+",
                            ps.f1,       // partKey
                            suppKey,     // suppKey
                            ps.f3,       // supplyCost
                            supplier.f7, // nationKey
                            ps.f4        // pName
                    ));
                }
            }

        } else if (op.equals("-")) {
            supplierSet.remove(supplier);
            if (supplierSet.isEmpty()) supplierState.remove(suppKey);
            else supplierState.put(suppKey, supplierSet);
        }
    }
}
    // MARK: JOIN 3 + nation
    public static class join3 extends CoProcessFunction<
            Tuple6<String, Integer, Integer, Float, Integer, String>,  // (op, partKey, suppKey, supplyCost, nationKey, pName)
            Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>, // Nation
            Tuple7<String, Integer, Integer, Float, String, Integer, String> // Output (operation, partKey, suppKey, supplyCost, pName, nationKey, nationName)
    > {

        private transient MapState<Integer, Set<Tuple6<String, Integer, Integer, Float, Integer, String>>> pssState; // Key: nationKey
        private transient MapState<Integer, Set<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>>> nationState; // Key: nationKey

        private void initStates() throws Exception {
            if (pssState == null) {
                pssState = getRuntimeContext().getMapState(
                        new MapStateDescriptor<>(
                                "pssState",
                                Types.INT,
                                Types.SET(Types.TUPLE(Types.STRING, Types.INT, Types.INT, Types.FLOAT, Types.INT, Types.STRING))
                        )
                );
            }
            if (nationState == null) {
                nationState = getRuntimeContext().getMapState(
                        new MapStateDescriptor<>(
                                "nationState",
                                Types.INT,
                                Types.SET(Types.TUPLE(Types.STRING, Types.STRING, Types.INT, Types.INT, Types.FLOAT, Types.FLOAT, Types.FLOAT, Types.INT, Types.STRING))
                        )
                );
            }
        }
        // join 2
        @Override
        public void processElement1(
                Tuple6<String, Integer, Integer, Float, Integer, String> pss,
                Context ctx,
                Collector<Tuple7<String, Integer, Integer, Float, String, Integer, String>> out) throws Exception {

            initStates();
            String op = pss.f0;
            Integer nationKey = pss.f4;

            Set<Tuple6<String, Integer, Integer, Float, Integer, String>> pssSet = pssState.get(nationKey);
            if (pssSet == null) pssSet = new HashSet<>();

            if (op.equals("+")) {
                pssSet.add(pss);
                pssState.put(nationKey, pssSet);

                // only join new PSS and existing nation
                Set<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> nationSet = nationState.get(nationKey);
                if (nationSet != null) {
                    for (Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String> nation : nationSet) {
                        out.collect(Tuple7.of(
                                "+",
                                pss.f1,       // partKey
                                pss.f2,       // suppKey
                                pss.f3,       // supplyCost
                                pss.f5,       // pName
                                pss.f4,       // nationKey
                                nation.f8     // nationName
                        ));
                    }
                }

            } else if (op.equals("-")) {
                pssSet.remove(pss);
                if (pssSet.isEmpty()) pssState.remove(nationKey);
                else pssState.put(nationKey, pssSet);
            }
        }

        @Override
        public void processElement2(
                Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String> nation,
                Context ctx,
                Collector<Tuple7<String, Integer, Integer, Float, String, Integer, String>> out) throws Exception {

            initStates();
            String op = nation.f0;
            Integer nationKey = nation.f7;

            Set<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> nationSet = nationState.get(nationKey);
            if (nationSet == null) nationSet = new HashSet<>();

            if (op.equals("+")) {
                nationSet.add(nation);
                nationState.put(nationKey, nationSet);

                // only join new Nation and existing PSS
                Set<Tuple6<String, Integer, Integer, Float, Integer, String>> pssSet = pssState.get(nationKey);
                if (pssSet != null) {
                    for (Tuple6<String, Integer, Integer, Float, Integer, String> pss : pssSet) {
                        out.collect(Tuple7.of(
                                "+",
                                pss.f1,       // partKey
                                pss.f2,       // suppKey
                                pss.f3,       // supplyCost
                                pss.f5,       // pName
                                pss.f4,       // nationKey
                                nation.f8     // nationName
                        ));
                    }
                }

            } else if (op.equals("-")) {
                nationSet.remove(nation);
                if (nationSet.isEmpty()) nationState.remove(nationKey);
                else nationState.put(nationKey, nationSet);
            }
        }
    }

    // MARK: JOIN 4 + Lineitem
    public static class join4 extends KeyedCoProcessFunction<
            Tuple2<Integer, Integer>, // key: (partKey, suppKey)
            Tuple7<String, Integer, Integer, Float, String, Integer, String>, // Nation record
            Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>, // Lineitem record
            Tuple11<String, String, Integer, Integer, Float, Float, Float, Float, Integer, String, Integer> // Output (operation,pName, partKey, suppKey, supplyCost, extendedprice, discount, quantity, nationKey, nationName, orderkey
    > {

        private transient MapState<Tuple2<Integer, Integer>, Set<Tuple7<String, Integer, Integer, Float, String, Integer, String>>> nationState;
        private transient MapState<Tuple2<Integer, Integer>, Set<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>>> lineitemState;

        private void initStates() throws Exception {
            if (nationState == null) {
                nationState = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                        "nationLineitem_nationState",
                        Types.TUPLE(Types.INT, Types.INT),
                        Types.SET(TypeInformation.of(new TypeHint<Tuple7<String, Integer, Integer, Float, String, Integer, String>>() {}))
                    )
                );
            }
            if (lineitemState == null) {
                lineitemState = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                        "nationLineitem_lineitemState",
                        Types.TUPLE(Types.INT, Types.INT),
                        Types.SET(TypeInformation.of(new TypeHint<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>>() {}))
                    )
                );
            }
        }
        // processing join3 
        @Override
        public void processElement1(
                Tuple7<String, Integer, Integer, Float, String, Integer, String> nationRec,
                Context ctx,
                Collector<Tuple11<String, String, Integer, Integer, Float, Float, Float, Float, Integer, String, Integer>> out
        ) throws Exception {
            initStates();
            String op = nationRec.f0;
            Tuple2<Integer, Integer> key = Tuple2.of(nationRec.f1, nationRec.f2);

            Set<Tuple7<String, Integer, Integer, Float, String, Integer, String>> nationSet = nationState.get(key);
            if (nationSet == null) nationSet = new HashSet<>();

            if (op.equals("+")) {
                nationSet.add(nationRec);
                nationState.put(key, nationSet);

                // Incremental join with existing lineitems
                Set<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> lineitemSet = lineitemState.get(key);
                if (lineitemSet != null) {
                    for (Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String> li : lineitemSet) {
                        out.collect(Tuple11.of(
                                "+",
                                nationRec.f4,  // pName
                                nationRec.f1,  // partKey
                                nationRec.f2,  // suppKey
                                nationRec.f3,  // supplyCost
                                li.f4, li.f5, li.f6, // extendedPrice, discount, quantity
                                nationRec.f5,  // nationKey
                                nationRec.f6,  // nationName
                                li.f7          // orderKey
                        ));
                    }
                }

            } else if (op.equals("-")) {
                nationSet.remove(nationRec);
                if (nationSet.isEmpty()) nationState.remove(key);
                else nationState.put(key, nationSet);
            }
        }

        @Override
        public void processElement2(
                Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String> liRec,
                Context ctx,
                Collector<Tuple11<String, String, Integer, Integer, Float, Float, Float, Float, Integer, String, Integer>> out
        ) throws Exception {
            initStates();
            String op = liRec.f0;
            Tuple2<Integer, Integer> key = Tuple2.of(liRec.f2, liRec.f3);

            Set<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> lineitemSet = lineitemState.get(key);
            if (lineitemSet == null) lineitemSet = new HashSet<>();

            if (op.equals("+")) {
                lineitemSet.add(liRec);
                lineitemState.put(key, lineitemSet);

                // Incremental join with existing nations
                Set<Tuple7<String, Integer, Integer, Float, String, Integer, String>> nationSet = nationState.get(key);
                if (nationSet != null) {
                    for (Tuple7<String, Integer, Integer, Float, String, Integer, String> nation : nationSet) {
                        out.collect(Tuple11.of(
                                "+",
                                nation.f4,  // pName
                                nation.f1, // partKey
                                nation.f2, // suppKey
                                nation.f3, // supplyCost
                                liRec.f4, liRec.f5, liRec.f6, // extendedPrice, discount, quantity
                                nation.f5, // nationKey
                                nation.f6, // nationName
                                liRec.f7  // orderKey
                        ));
                    }
                }

            } else if (op.equals("-")) {
                lineitemSet.remove(liRec);
                if (lineitemSet.isEmpty()) lineitemState.remove(key);
                else lineitemState.put(key, lineitemSet);
            }
        }
    }

    // MARK: JOIN 5: Lineitem + Orders -> Profit
    public static class join5 extends CoProcessFunction<
            Tuple11<String, String, Integer, Integer, Float, Float, Float, Float, Integer, String, Integer>, // enriched lineitem
            Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>,                  // orders
            Tuple4<String, String, String, Float>                                                      // output: op, nation, year, profit
    > {

        private transient MapState<Integer, Set<Tuple11<String, String, Integer, Integer, Float, Float, Float, Float, Integer, String, Integer>>> lineitemState;
        private transient MapState<Integer, Set<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>>> ordersState;

        private void initStates() throws Exception {
            if (lineitemState == null) {
                lineitemState = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                        "lineitemOrders_lineitemState",
                        Types.INT,
                        Types.SET(Types.TUPLE(Types.STRING, Types.STRING, Types.INT, Types.INT, Types.FLOAT, Types.FLOAT, Types.FLOAT, Types.FLOAT, Types.INT, Types.STRING, Types.INT))
                    )
                );
            }
            if (ordersState == null) {
                ordersState = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                        "lineitemOrders_ordersState",
                        Types.INT,
                        Types.SET(Types.TUPLE(Types.STRING, Types.STRING, Types.INT, Types.INT, Types.FLOAT, Types.FLOAT, Types.FLOAT, Types.INT, Types.STRING))
                    )
                );
            }
        }

        @Override
        public void processElement1(
                Tuple11<String, String, Integer, Integer, Float, Float, Float, Float, Integer, String, Integer> li,
                Context ctx,
                Collector<Tuple4<String, String, String, Float>> out
        ) throws Exception {
            initStates();
            int orderKey = li.f10;
            String op = li.f0;

            Set<Tuple11<String, String, Integer, Integer, Float, Float, Float, Float, Integer, String, Integer>> liSet = lineitemState.get(orderKey);
            if (liSet == null) liSet = new HashSet<>();

            if (op.equals("+")) liSet.add(li);
            else if (op.equals("-")) liSet.remove(li);

            if (liSet.isEmpty()) lineitemState.remove(orderKey);
            else lineitemState.put(orderKey, liSet);

            // join order
            Set<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> orderSet = ordersState.get(orderKey);
            if (orderSet != null) {
                for (Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String> order : orderSet) {
                    float revenue = li.f5 * (1 - li.f6); //        l.l_extendedprice * (1 - l.l_discount) 
                    float supplyCost = li.f4; //ps.ps_supplycost
                    float quantity = li.f7; //l.l_quantity
                    float profit = revenue - supplyCost * quantity; //l.l_extendedprice * (1 - l.l_discount) - ps.ps_supplycost * l.l_quantity AS amount
                    String year = String.valueOf(order.f7); // order year
                    out.collect(Tuple4.of(li.f0, li.f9, year, profit));
                }
            }
        }

        @Override
        public void processElement2(
                Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String> order,
                Context ctx,
                Collector<Tuple4<String, String, String, Float>> out
        ) throws Exception {
            initStates();
            int orderKey = order.f3;
            String op = order.f0;

            // update orders state
            Set<Tuple9<String, String, Integer, Integer, Float, Float, Float, Integer, String>> orderSet = ordersState.get(orderKey);
            if (orderSet == null) orderSet = new HashSet<>();

            if (op.equals("+")) orderSet.add(order);
            else if (op.equals("-")) orderSet.remove(order);

            if (orderSet.isEmpty()) ordersState.remove(orderKey);
            else ordersState.put(orderKey, orderSet);

            // update join lineitems
            Set<Tuple11<String, String, Integer, Integer, Float, Float, Float, Float, Integer, String, Integer>> liSet = lineitemState.get(orderKey);
            if (liSet != null) {
                for (Tuple11<String, String, Integer, Integer, Float, Float, Float, Float, Integer, String, Integer> li : liSet) {
                    float revenue = li.f5 * (1 - li.f6);
                    float supplyCost = li.f4;
                    float quantity = li.f7;
                    float profit = revenue - supplyCost * quantity;
                    String year = String.valueOf(order.f7);
                    out.collect(Tuple4.of(li.f0, li.f9, year, profit));
                }
            }
        }
    }

    // MARK: Aggreation Process
    public static class ProfitAggregationProcessFunction
                extends KeyedProcessFunction<Tuple2<String, Integer>,
                                            Tuple4<String, String, String, Float>,
                                            Tuple3<String, Integer, Float>> {

            private transient ValueState<Float> sumState; 

            @Override
            public void processElement(
                    Tuple4<String, String, String, Float> value,
                    Context ctx,
                    Collector<Tuple3<String, Integer, Float>> out) throws Exception {

                if (sumState == null) {
                    ValueStateDescriptor<Float> desc =
                            new ValueStateDescriptor<>("aggProfit", Float.class);
                    sumState = getRuntimeContext().getState(desc);
                }

                Float cur = sumState.value();
                if (cur == null) cur = 0f;

                float delta = value.f3;
                // sum the profit
                cur += delta;

                sumState.update(cur);
                out.collect(Tuple3.of(value.f1, Integer.parseInt(value.f2.trim()), cur));
            }
        }
}
