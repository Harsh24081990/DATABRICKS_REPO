
df = spark.read.format("jdbc").options(
    url="jdbc:mysql://localhost:3306/db",
    driver="com.mysql.jdbc.Driver",
    dbtable="employee",
    user="root",
    password="pass"
).load()
