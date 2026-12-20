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
 * MapReduce Job 1: Total Sales Calculation.
 * Input : orders.csv (order_id,customer_id,order_date,order_timestamp,city,country,
 *                     order_status,total_amount,item_count,payment_method,payment_status)
 * Output: metric \t value
 *         ALL_ORDERS: gross order count, total gross value, average order value
 *         COMPLETED_ORDERS: completed order count, completed revenue, average completed AOV
 */
public class TotalSalesJob {

    public static class TotalSalesMapper extends Mapper<LongWritable, Text, Text, Text> {
        private static final Text KEY_ALL = new Text("ALL_ORDERS");
        private static final Text KEY_COMPLETED = new Text("COMPLETED_ORDERS");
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
                String status = cols[6];
                double amount = Double.parseDouble(cols[7]);
                outValue.set("1," + amount);
                context.write(KEY_ALL, outValue);
                if ("Completed".equalsIgnoreCase(status)) {
                    context.write(KEY_COMPLETED, outValue);
                }
            } catch (NumberFormatException ex) {
                context.getCounter("ECOMMERCE", "NUMERIC_PARSE_ERRORS").increment(1);
            }
        }
    }

    public static class TotalSalesReducer extends Reducer<Text, Text, Text, Text> {
        private final Text outValue = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            long count = 0;
            double totalRevenue = 0.0;
            for (Text val : values) {
                String[] parts = val.toString().split(",");
                count += Long.parseLong(parts[0]);
                totalRevenue += Double.parseDouble(parts[1]);
            }
            double avg = count > 0 ? totalRevenue / count : 0.0;
            outValue.set(String.format(Locale.US, "%d\t%.2f\t%.2f", count, totalRevenue, avg));
            context.write(key, outValue);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: TotalSalesJob <orders_input_path> <output_path>");
            System.exit(2);
        }
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Ecommerce - Total Sales Calculation");
        job.setJarByClass(TotalSalesJob.class);

        job.setMapperClass(TotalSalesMapper.class);
        job.setReducerClass(TotalSalesReducer.class);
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
