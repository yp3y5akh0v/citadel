import os
import citadeldb

key = os.environ["CITADEL_KEY"]
with citadeldb.connect(key=key) as demo:
    demo.execute("CREATE TABLE tasks (id INTEGER PRIMARY KEY)")
    with demo.watch("SELECT COUNT(*) FROM tasks") as tasks:
        print(tasks.answer.rows)
        demo.execute("INSERT INTO tasks VALUES (1), (2)")
        changed = tasks.poll()
        if changed is not None:
            print(changed.rows)
