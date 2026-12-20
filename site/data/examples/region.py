model_dir = input(
    "Model directory: "
).strip()
embedder = citadeldb.KodamaEmbedder(
    model_dir, preset="e5-large"
)
mem = db.memory()
mem.create_encrypted_region(
    "project", embedder
)
