package com.ecommerce.analytics;

import java.io.IOException;
import java.util.Locale;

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
 * MapReduce Job 6: Customer Purchase Frequency & Segmentation.
 * Input : orders.csv
 * Output: customer_id \t total_orders \t completed_orders \t total_spend \t completed_spend \t segment
 */
public class CustomerFrequencyJob {

    public static class CustomerFrequencyMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outValue = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.isEmpty() || line.startsWith("order_id,")) {
                return;
            }
            String[] cols = CsvParser.parseLine(line);
            if (cols.length < 11) {
                context.getCounter("ECOMMERCE", "MALFORMED_ROWS").increment(1);
                return;
            }
            try {
                String customerId = cols[1];
                boolean completed = "Completed".equalsIgnoreCase(cols[6]);
                double amount = Double.parseDouble(cols[7]);

                outKey.set(customerId);
                outValue.set("1\t" + (completed ? "1" : "0") + "\t" + amount + "\t" + (completed ? amount : 0.0));
                context.write(outKey, outValue);
            } catch (NumberFormatException ex) {
                context.getCounter("ECOMMERCE", "NUMERIC_PARSE_ERRORS").increment(1);
            }
        }
    }

    public static class CustomerFrequencyReducer extends Reducer<Text, Text, Text, Text> {
        private final Text outValue = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            long totalOrders = 0;
            long completedOrders = 0;
            double totalSpend = 0.0;
            double completedSpend = 0.0;

            for (Text val : values) {
                String[] parts = val.toString().split("\t");
                if (parts.length < 4) {
                    continue;
                }
                totalOrders += Long.parseLong(parts[0]);
                completedOrders += Long.parseLong(parts[1]);
                totalSpend += Double.parseDouble(parts[2]);
                completedSpend += Double.parseDouble(parts[3]);
            }

            String segment;
            if (completedSpend >= 5000.0 || completedOrders >= 12) {
                segment = "VIP";
            } else if (completedSpend >= 2000.0 || completedOrders >= 6) {
                segment = "Loyal";
            } else if (completedOrders >= 2) {
                segment = "Repeat";
            } else {
                segment = "One-Time";
            }

            outValue.set(String.format(
                    Locale.US, "%d\t%d\t%.2f\t%.2f\t%s",
                    totalOrders, completedOrders, totalSpend, completedSpend, segment
            ));
            context.write(key, outValue);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: CustomerFrequencyJob <orders_input_path> <output_path>");
            System.exit(2);
        }
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Ecommerce - Customer Purchase Frequency");
        job.setJarByClass(CustomerFrequencyJob.class);

        job.setMapperClass(CustomerFrequencyMapper.class);
        job.setReducerClass(CustomerFrequencyReducer.class);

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
