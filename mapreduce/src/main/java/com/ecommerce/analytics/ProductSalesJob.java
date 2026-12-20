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
 * MapReduce Job 2: Product-wise Sales Analysis.
 * Input : order_items.csv (order_item_id,order_id,product_id,category,product_name,
 *                          quantity,unit_price,line_total,order_date)
 * Output: product_id \t product_name \t category \t total_units \t total_revenue \t order_line_count
 */
public class ProductSalesJob {

    public static class ProductSalesMapper extends Mapper<LongWritable, Text, Text, Text> {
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
                outValue.set(productName + "\t" + category + "\t" + qty + "\t" + lineTotal + "\t1");
                context.write(outKey, outValue);
            } catch (NumberFormatException ex) {
                context.getCounter("ECOMMERCE", "NUMERIC_PARSE_ERRORS").increment(1);
            }
        }
    }

    public static class ProductSalesReducer extends Reducer<Text, Text, Text, Text> {
        private final Text outValue = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            String productName = "";
            String category = "";
            long totalQty = 0;
            double totalRevenue = 0.0;
            long lineCount = 0;

            for (Text val : values) {
                String[] parts = val.toString().split("\t");
                if (parts.length < 5) {
                    continue;
                }
                if (productName.isEmpty()) {
                    productName = parts[0];
                    category = parts[1];
                }
                totalQty += Long.parseLong(parts[2]);
                totalRevenue += Double.parseDouble(parts[3]);
                lineCount += Long.parseLong(parts[4]);
            }
            outValue.set(String.format(
                    Locale.US, "%s\t%s\t%d\t%.2f\t%d", productName, category, totalQty, totalRevenue, lineCount
            ));
            context.write(key, outValue);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: ProductSalesJob <order_items_input_path> <output_path>");
            System.exit(2);
        }
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Ecommerce - Product-wise Sales Analysis");
        job.setJarByClass(ProductSalesJob.class);

        job.setMapperClass(ProductSalesMapper.class);
        job.setCombinerClass(ProductSalesReducer.class);
        job.setReducerClass(ProductSalesReducer.class);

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
