<img width="542" alt="image" src="https://github.com/user-attachments/assets/0b9ad283-3048-4eda-8b0a-eec5e79bc86f">

--------------------------------------------------------------------
🔹 𝗧𝗮𝘀𝗸:
• Each partition has an associated Task, representing the smallest unit of work.
• Formula: 𝙉𝙪𝙢𝙗𝙚𝙧 𝙤𝙛 𝙏𝙖𝙨𝙠𝙨 = 𝙉𝙪𝙢𝙗𝙚𝙧 𝙤𝙛 𝙋𝙖𝙧𝙩𝙞𝙩𝙞𝙤𝙣𝙨
• Key Insight: Tasks enable Spark’s parallel processing by dividing work across partitions.

🔹 𝗝𝗼𝗯
• Each action (like collect, save, etc.) triggers a new Job.
• Formula: 𝙉𝙪𝙢𝙗𝙚𝙧 𝙤𝙛 𝙅𝙤𝙗𝙨 = 𝙉𝙪𝙢𝙗𝙚𝙧 𝙤𝙛 𝘼𝙘𝙩𝙞𝙤𝙣𝙨 𝙚𝙭𝙚𝙘𝙪𝙩𝙚𝙙
• Key Insight: Every time you perform an action, Spark generates a Job to carry out the computation, making actions essential for initiating work.

🔹 𝗦𝘁𝗮𝗴𝗲
• A Stage is created based on transformation types (narrow vs. wide).
• Formula: 𝙉𝙪𝙢𝙗𝙚𝙧 𝙤𝙛 𝙎𝙩𝙖𝙜𝙚𝙨 = 𝙉𝙪𝙢𝙗𝙚𝙧 𝙤𝙛 𝙒𝙞𝙙𝙚 𝙏𝙧𝙖𝙣𝙨𝙛𝙤𝙧𝙢𝙖𝙩𝙞𝙤𝙣𝙨 + 1
• Key Insight: Each wide transformation (e.g., reduceByKey, groupByKey) triggers shuffling and a new Stage. Minimizing wide transformations can reduce shuffle costs.

💼 Pro Tip: Use narrow transformations early on to minimize data shuffling and optimize your Spark jobs! Every transformation and action adds up, so a little optimization can go a long way.

---------------------------------------------------------------
