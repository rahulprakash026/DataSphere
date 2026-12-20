package com.ecommerce.analytics;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.TreeMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

/**
 * MapReduce Job 5: Top-Selling Products (Top-K pattern).
 * Input : order_items.csv
 * Config: ecommerce.topk (default 20)
 * Output: rank \t product_id \t product_name \t category \t total_units \t total_revenue
 *
 * Uses a single reducer maintaining a bounded TreeMap (sorted by revenue ascending)
 * so only the Top-K highest-revenue products remain in memory before descending emission.
 */
public class TopSellingProductsJob {

    public static class TopProductsMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outValue = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.isEmpty() || line.startsWith("order_item_id,")) {
                return;
            }
            String[] cols = CsvParser.parseLine(line);
            if (cols.length < 9) {
                context.getCounter("ECOMMERCE", "MALFORMED_ROWS").increment(1);
                return;
            }
            try {
                String productId = cols[2];
                String category = cols[3];
                String productName = cols[4].replace("\t", " ");
                long qty = Long.parseLong(cols[5]);
                double lineTotal = Double.parseDouble(cols[7]);

                outKey.set(productId);
                outValue.set(productName + "\t" + category + "\t" + qty + "\t" + lineTotal);
                context.write(outKey, outValue);
            } catch (NumberFormatException ex) {
                context.getCounter("ECOMMERCE", "NUMERIC_PARSE_ERRORS").increment(1);
            }
        }
    }

    public static class TopProductsReducer extends Reducer<Text, Text, Text, Text> {
        private static final Comparator<String> KEY_CMP = Comparator.naturalOrder();
        private final TreeMap<String, String> topMap = new TreeMap<>(KEY_CMP);
        private int topK = 20;

        @Override
        protected void setup(Context context) {
            topK = context.getConfiguration().getInt("ecommerce.topk", 20);
        }

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) {
            String productName = "";
            String category = "";
            long totalQty = 0;
            double totalRevenue = 0.0;

            for (Text val : values) {
                String[] parts = val.toString().split("\t");
                if (parts.length < 4) {
                    continue;
                }
                if (productName.isEmpty()) {
                    productName = parts[0];
                    category = parts[1];
                }
                totalQty += Long.parseLong(parts[2]);
                totalRevenue += Double.parseDouble(parts[3]);
            }

            // Zero-padded composite sort key: revenue|productId (deterministic tie-break)
            String sortKey = String.format(Locale.US, "%016.2f|%s", totalRevenue, key.toString());
            String payload = String.format(Locale.US, "%s\t%s\t%s\t%d\t%.2f",
                    key.toString(), productName, category, totalQty, totalRevenue);
            topMap.put(sortKey, payload);
            if (topMap.size() > topK) {
                topMap.remove(topMap.firstKey());
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            List<String> ranked = new ArrayList<>(topMap.values());
            Collections.reverse(ranked);
            int rank = 1;
            for (String row : ranked) {
                context.write(new Text(String.valueOf(rank++)), new Text(row));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: TopSellingProductsJob <order_items_input_path> <output_path> [topK]");
            System.exit(2);
        }
        Configuration conf = new Configuration();
        if (args.length >= 3) {
            conf.setInt("ecommerce.topk", Integer.parseInt(args[2]));
        }
        Job job = Job.getInstance(conf, "Ecommerce - Top Selling Products");
        job.setJarByClass(TopSellingProductsJob.class);

        job.setMapperClass(TopProductsMapper.class);
        job.setReducerClass(TopProductsReducer.class);
        job.setNumReduceTasks(1);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
