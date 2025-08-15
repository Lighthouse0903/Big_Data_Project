import uuid

NAMESPACE_UUID = uuid.UUID("9a5963f8-5a5c-4b8c-aa46-1068af074546")


def generate_uuid(name):
    if not name:
        return None
    return str(uuid.uuid5(NAMESPACE_UUID, name))
