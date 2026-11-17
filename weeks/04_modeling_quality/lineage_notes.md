# Lineage notes: daily_store_sales (you fill this in)

For each gold column, write the silver source and the transformation.

| Gold column  | Silver source                                                      | Transformation                                                                                  |
| ------------ | ------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------- |
| store_id     | silver transaction                                                 | group-by key                                                                                    |
| sale_date    | silver transaction                                                 | cast timestamp to date, then group by                                                           |
| total_sales  | silver transaction                                                 | sum                                                                                             |
| fuel_gallons | silver transaction                                                 | sum                                                                                             |
| avg_temp     | silver weather + silver store (+ silver transaction for the date) | join weather to stores' region via store_id, match on region and sale date, then average temp_f |

Then answer in two sentences: if `total_sales` looks wrong, which layers do you inspect, in what order?

I would first look into the gold layer's aggregation, such as the sum, or grouping by, because data flows one way, and every layer can be rebuilt from the previous layer. If the gold layer is fine, I would go down to the silver layer of the transaction table, looking into the transformation of the data, such as duplicate transaction, and if this layer is also fine, I would look into the bronze layer because this is where we can find the data as it arrived.
