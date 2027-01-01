package trino
import rego.v1

default allow := false

# Extract JWT token from Authorization header
bearer_token := substring(input.user.token, 7, -1) if {
    input.user.token
    startswith(input.user.token, "Bearer ")
}

# For nginx forwarded headers
bearer_token := substring(input.headers.authorization, 7, -1) if {
    input.headers.authorization
    startswith(input.headers.authorization, "Bearer ")
}

# Decode JWT payload (note: in production use proper JWT verification)
# For now, we'll extract payload without verification for testing
jwt_parts := split(bearer_token, ".") if bearer_token
jwt_payload_raw := base64url.decode(jwt_parts[1]) if count(jwt_parts) == 3
jwt_payload := json.unmarshal(jwt_payload_raw) if jwt_payload_raw

# Extract user roles from JWT token
user_roles := jwt_payload.realm_access.roles if jwt_payload.realm_access.roles
user_roles := [] if not jwt_payload.realm_access.roles

# Debug: log what we receive (remove in production)
debug_info := {
    "input": input,
    "bearer_token_exists": bearer_token != "",
    "jwt_payload": jwt_payload,
    "user_roles": user_roles,
    "action": action
}

# Admin has full access
allow if {
    "admin" in user_roles
}

# Data engineer has create, drop, read, write permissions
allow if {
    "data-engineer" in user_roles
    action in ["create_table", "drop_table", "read", "write", "create_schema", "drop_schema"]
}

# Data analyst has read-only permissions
allow if {
    "data-analyst" in user_roles
    action == "read"
}

# Action mapping based on HTTP method and path
action := "read" if {
    input.method == "GET"
}

action := "create_table" if {
    input.method == "POST"
    contains(input.path, "/tables")
}

action := "create_schema" if {
    input.method == "POST"
    contains(input.path, "/namespaces")
}

action := "drop_table" if {
    input.method == "DELETE"
    contains(input.path, "/tables")
}

action := "drop_schema" if {
    input.method == "DELETE"
    contains(input.path, "/namespaces")
}

action := "write" if {
    input.method in ["PUT", "PATCH"]
}

# Default to read for unknown methods
action := "read" if {
    not input.method in ["GET", "POST", "DELETE", "PUT", "PATCH"]
}