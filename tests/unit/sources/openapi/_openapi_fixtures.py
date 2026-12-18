"""OpenAPI documents used by the OpenAPI connector tests.

* ``PETSTORE_OPENAPI3`` (OpenAPI 3.0): the document the simulator harness serves.
  Covers offset, page and cursor pagination, a path-parameter table, an
  envelope, a recursive schema and a free-form object.
* ``PETSTORE_SWAGGER2`` (Swagger 2.0): the same API shape in the 2.0 dialect.
* ``RICHER_OPENAPI31`` (OpenAPI 3.1): type arrays, const, oneOf/allOf, recursive
  objects, Link-header pagination and a two-array envelope.
"""

import json

_PET_PROPERTIES = {
    "id": {"type": "integer", "format": "int64"},
    "name": {"type": "string"},
    "status": {"type": "string", "enum": ["available", "sold"]},
    "tags": {"type": "array", "items": {"type": "string"}},
    "category": {"$ref": "#/components/schemas/Category"},
    "created_at": {"type": "string", "format": "date-time"},
    "attributes": {"type": "object", "additionalProperties": {"type": "string"}},
    "parent": {"$ref": "#/components/schemas/Pet"},
}

PETSTORE_OPENAPI3 = {
    "openapi": "3.0.3",
    "info": {"title": "Petstore fixture", "version": "1.0.0"},
    "servers": [{"url": "https://petstore.fixture.test/v1"}],
    "paths": {
        "/pets": {
            "get": {
                "operationId": "listPets",
                "parameters": [
                    {"name": "limit", "in": "query", "schema": {"type": "integer"}},
                    {"name": "offset", "in": "query", "schema": {"type": "integer"}},
                ],
                "responses": {
                    "200": {
                        "description": "A page of pets",
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "array",
                                    "items": {"$ref": "#/components/schemas/Pet"},
                                }
                            }
                        },
                    }
                },
            },
            "post": {
                "operationId": "createPet",
                "responses": {"201": {"description": "created"}},
            },
        },
        "/pets/{petId}": {
            "get": {
                "operationId": "getPet",
                "parameters": [
                    {"name": "petId", "in": "path", "required": True, "schema": {"type": "integer"}}
                ],
                "responses": {
                    "200": {
                        "description": "one pet",
                        "content": {
                            "application/json": {"schema": {"$ref": "#/components/schemas/Pet"}}
                        },
                    }
                },
            }
        },
        "/stores/{storeId}/toys": {
            "get": {
                "parameters": [
                    {
                        "name": "storeId",
                        "in": "path",
                        "required": True,
                        "schema": {"type": "string"},
                    },
                    {"name": "page", "in": "query", "schema": {"type": "integer", "default": 1}},
                    {"name": "per_page", "in": "query", "schema": {"type": "integer"}},
                ],
                "responses": {
                    "200": {
                        "description": "toys",
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "properties": {
                                        "data": {
                                            "type": "array",
                                            "items": {"$ref": "#/components/schemas/Toy"},
                                        }
                                    },
                                }
                            }
                        },
                    }
                },
            }
        },
        "/orders": {
            "get": {
                "operationId": "list-orders",
                "parameters": [
                    {
                        "name": "updated_since",
                        "in": "query",
                        "schema": {"type": "string", "format": "date-time"},
                    },
                    {"name": "offset", "in": "query", "schema": {"type": "integer"}},
                    {"name": "limit", "in": "query", "schema": {"type": "integer"}},
                ],
                "responses": {
                    "200": {
                        "description": "orders",
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "properties": {
                                        "items": {
                                            "type": "array",
                                            "items": {"$ref": "#/components/schemas/Order"},
                                        },
                                        "next_cursor": {"type": "string"},
                                    },
                                }
                            }
                        },
                    }
                },
            }
        },
        "/status": {
            "get": {
                "operationId": "getStatus",
                "responses": {
                    "200": {
                        "description": "status",
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "properties": {"ok": {"type": "boolean"}},
                                }
                            }
                        },
                    }
                },
            }
        },
        "/tags": {
            "get": {
                "operationId": "listTags",
                "responses": {
                    "200": {
                        "description": "tag names",
                        "content": {
                            "application/json": {
                                "schema": {"type": "array", "items": {"type": "string"}}
                            }
                        },
                    }
                },
            }
        },
    },
    "components": {
        "schemas": {
            "Pet": {"type": "object", "properties": _PET_PROPERTIES},
            "Category": {
                "type": "object",
                "properties": {"id": {"type": "integer"}, "name": {"type": "string"}},
            },
            "Toy": {
                "type": "object",
                "properties": {"id": {"type": "integer"}, "kind": {"type": "string"}},
            },
            "Order": {
                "allOf": [
                    {
                        "type": "object",
                        "properties": {"id": {"type": "integer"}},
                    },
                    {
                        "type": "object",
                        "properties": {
                            "updated_at": {"type": "string", "format": "date-time"},
                            "total": {"type": "number"},
                            "lines": {
                                "type": "array",
                                "items": {
                                    "type": "object",
                                    "properties": {
                                        "sku": {"type": "string"},
                                        "qty": {"type": "integer"},
                                    },
                                },
                            },
                        },
                    },
                ]
            },
        }
    },
}


PETSTORE_SWAGGER2 = {
    "swagger": "2.0",
    "info": {"title": "Petstore fixture", "version": "1.0.0"},
    "host": "petstore.fixture.test",
    "basePath": "/v2",
    "schemes": ["https"],
    "produces": ["application/json"],
    "paths": {
        "/pets": {
            "get": {
                "operationId": "listPets",
                "parameters": [
                    {"name": "limit", "in": "query", "type": "integer", "format": "int32"},
                    {"name": "offset", "in": "query", "type": "integer", "format": "int32"},
                ],
                "responses": {
                    "200": {
                        "description": "pets",
                        "schema": {"type": "array", "items": {"$ref": "#/definitions/Pet"}},
                    }
                },
            }
        }
    },
    "definitions": {
        "Pet": {
            "type": "object",
            "properties": {
                "id": {"type": "integer", "format": "int64"},
                "name": {"type": "string"},
                "price": {"type": "number", "format": "float"},
                "tags": {"type": "array", "items": {"type": "string"}},
                "owner": {"$ref": "#/definitions/Owner"},
            },
        },
        "Owner": {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "pets": {"type": "array", "items": {"$ref": "#/definitions/Pet"}},
            },
        },
    },
}


RICHER_OPENAPI31 = {
    "openapi": "3.1.0",
    "info": {"title": "Richer fixture", "version": "2.0.0"},
    "servers": [
        {
            "url": "https://richer.fixture.test/api/{version}",
            "variables": {"version": {"default": "v2"}},
        }
    ],
    "paths": {
        "/events": {
            "get": {
                "operationId": "listEvents",
                "parameters": [
                    {"name": "per_page", "in": "query", "schema": {"type": "integer"}},
                ],
                "responses": {
                    "200": {
                        "description": "events",
                        "headers": {"Link": {"schema": {"type": "string"}}},
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "array",
                                    "items": {"$ref": "#/components/schemas/Event"},
                                }
                            }
                        },
                    }
                },
            }
        },
        "/reports": {
            "get": {
                "operationId": "listReports",
                "responses": {
                    "200": {
                        "description": "reports",
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "properties": {
                                        "data": {
                                            "type": "array",
                                            "items": {"$ref": "#/components/schemas/Report"},
                                        },
                                        "items": {
                                            "type": "array",
                                            "items": {
                                                "type": "object",
                                                "properties": {"ref": {"type": "string"}},
                                            },
                                        },
                                    },
                                }
                            }
                        },
                    }
                },
            }
        },
        "/nodes": {
            "get": {
                "operationId": "listNodes",
                "responses": {
                    "200": {
                        "description": "nodes",
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "properties": {
                                        "result": {
                                            "type": "object",
                                            "properties": {
                                                "elements": {
                                                    "type": "array",
                                                    "items": {"$ref": "#/components/schemas/Node"},
                                                }
                                            },
                                        }
                                    },
                                }
                            }
                        },
                    }
                },
            }
        },
    },
    "components": {
        "schemas": {
            "Event": {
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": {"type": "integer"},
                    "kind": {"const": "click"},
                    "note": {"type": ["string", "null"]},
                    "amount": {"oneOf": [{"type": "number"}, {"type": "null"}]},
                    "target": {
                        "oneOf": [
                            {"$ref": "#/components/schemas/User"},
                            {"$ref": "#/components/schemas/Group"},
                        ]
                    },
                    "happened_on": {"type": "string", "format": "date"},
                    "payload": {"type": "object", "additionalProperties": True},
                    "extra": {"type": ["integer", "string"]},
                },
            },
            "User": {
                "type": "object",
                "properties": {"user_id": {"type": "integer"}, "name": {"type": "string"}},
            },
            "Group": {
                "type": "object",
                "properties": {"group_id": {"type": "integer"}, "name": {"type": "string"}},
            },
            "Report": {
                "type": "object",
                "properties": {"report_id": {"type": "integer"}, "title": {"type": "string"}},
            },
            "Node": {
                "type": "object",
                "properties": {
                    "id": {"type": "integer"},
                    "children": {"type": "array", "items": {"$ref": "#/components/schemas/Node"}},
                    "parent": {"$ref": "#/components/schemas/Node"},
                },
            },
        }
    },
}


def dump(document: dict) -> str:
    """The document as JSON text, the form the connector's ``spec_json`` option takes."""
    return json.dumps(document)
