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
 * MapReduce Job 7: Payment Method Analysis.
 * Input : payments.csv (payment_id,order_id,customer_id,payment_date,payment_method,
 *                       payment_status,amount,transaction_ref)
 * Output: payment_method \t tx_count \t success_count \t failed_count \t refunded_count \t total_amount \t success_amount
 */
public class PaymentMethodJob {

    public static class PaymentMethodMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outValue = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.isEmpty() || line.startsWith("payment_id,")) {
                return;
            }
            String[] cols = CsvParser.parseLine(line);
            if (cols.length < 8) {
                context.getCounter("ECOMMERCE", "MALFORMED_ROWS").increment(1);
                return;
            }
            try {
                String method = cols[4].replace("\t", " ");
                String status = cols[5];
                double amount = Double.parseDouble(cols[6]);

                int success = "Success".equalsIgnoreCase(status) ? 1 : 0;
                int failed = "Failed".equalsIgnoreCase(status) ? 1 : 0;
                int refunded = "Refunded".equalsIgnoreCase(status) ? 1 : 0;
                double successAmt = success == 1 ? amount : 0.0;

                outKey.set(method);
                outValue.set("1\t" + success + "\t" + failed + "\t" + refunded + "\t" + amount + "\t" + successAmt);
                context.write(outKey, outValue);
            } catch (NumberFormatException ex) {
                context.getCounter("ECOMMERCE", "NUMERIC_PARSE_ERRORS").increment(1);
            }
        }
    }

    public static class PaymentMethodReducer extends Reducer<Text, Text, Text, Text> {
        private final Text outValue = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            long txCount = 0;
            long successCount = 0;
            long failedCount = 0;
            long refundedCount = 0;
            double totalAmount = 0.0;
            double successAmount = 0.0;

            for (Text val : values) {
                String[] parts = val.toString().split("\t");
                if (parts.length < 6) {
                    continue;
                }
                txCount += Long.parseLong(parts[0]);
                successCount += Long.parseLong(parts[1]);
                failedCount += Long.parseLong(parts[2]);
                refundedCount += Long.parseLong(parts[3]);
                totalAmount += Double.parseDouble(parts[4]);
                successAmount += Double.parseDouble(parts[5]);
            }

            outValue.set(String.format(
                    Locale.US, "%d\t%d\t%d\t%d\t%.2f\t%.2f",
                    txCount, successCount, failedCount, refundedCount, totalAmount, successAmount
            ));
            context.write(key, outValue);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: PaymentMethodJob <payments_input_path> <output_path>");
            System.exit(2);
        }
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Ecommerce - Payment Method Analysis");
        job.setJarByClass(PaymentMethodJob.class);

        job.setMapperClass(PaymentMethodMapper.class);
        job.setCombinerClass(PaymentMethodReducer.class);
        job.setReducerClass(PaymentMethodReducer.class);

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
