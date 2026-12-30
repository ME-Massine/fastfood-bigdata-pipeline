delivered = (orders
             .filter(F.col("status") == "DELIVERED")
             .dropDuplicates(["order_id", "status"]))

restaurants_ref = restaurants.select(
    "restaurant_id",
    F.col("name").alias("restaurant_name"),
    "category")

enriched = delivered.join(restaurants_ref, on="restaurant_id", how="inner")

ca_cat_city = (enriched.groupBy("city", "category")
               .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
                    F.count("*").alias("nb_commandes"))
               .orderBy("city", F.desc("ca_mad")))
