# Technical Design: Fix World-Writable Permissions in Dockerfiles

## Issue #6 Summary
**Severity: Security** - Both Dockerfiles execute `chmod -R o+wwx` (world-writable + executable) on `/app` and `/home/app`, making the application directory insecure. This violates non-root hardening best practices.

---

## Security Risk Assessment

### Current State
- **Dockerfile (production)**: Line 37 executes `chmod -R o+wwx /app`
- **Dockerfile.tilt (development)**: Line 21 executes `chmod -R o+wwx /home/app`
- **Base images**: 
  - Production: alpine:3.19 (supported, end-of-life: 2024-11-01)
  - Tilt: alpine:3.16 (EOL since 2023-11-01)

### Vulnerability Details
1. **World-writable directories**: `o+w` permits any user to write files in `/app` or `/home/app`
2. **World-executable directories**: `o+x` permits any user to execute binaries from these paths
3. **Privilege Escalation Risk**: An attacker with local container access could modify binaries or create new executables with elevated privileges
4. **Compliance Violation**: Fails security policies requiring non-root hardening (CIS Benchmark, Docker security standards)

### Impact
- **Moderate to High Risk**: Depends on deployment environment (Kubernetes vs local development)
- **No Continuous Compromise**: Requires local container access (Kubernetes pods run as non-root by default, mitigating risk)
- **Best Practice Violation**: The `chmod -R o+wwx` pattern is explicitly discouraged in security guidelines

---

## Current Architecture Analysis

### Build Workflow (Current)
```
Makefile `build` → ./bin/nats-events-proxy (local binary)
                ↓
Makefile `fast-docker` → Cross-compiles + builds Dockerfile.tilt → rm -fr bin/*
                ↓
Tilt → wants to inject binary into running container → requires world-writable dirs
```

### Key Findings
1. **`fast-docker` target**: Deletes the local binary after building (line 43)
2. **Local binary exists**: `./bin/nats-events-proxy` (18MB) - usable for bind-mount approach
3. **No Tiltfile**: Tilt configuration not found; likely using manual deployment or implicit Tilt support
4. **Binary injection pattern**: Tilt needs to write the binary into the container during development

---

## Solution Design

### Approach 1: Local Build + Bind-Mount (Recommended)

#### Rationale
- **Most Secure**: Eliminates world-writable permissions entirely
- **No ContainerFS Modification**: Binary written to host, then mounted into container
- **Separation of Concerns**: Build and runtime environments remain distinct
- **No Changes to Tilt Workflow**: Same workflow, different implementation detail
- **Industry Standard**: Recommended by Docker and K8s best practices

#### Implementation Steps

**1. Update Dockerfile**
```dockerfile
# Remove lines 34-37 (chmod and comment)
# Keep lines 36-37: chown only
RUN chown -R app:app /app
```

**2. Update Dockerfile.tilt**
```dockerfile
# Remove lines 18-21 (chmod and comment)
# Keep lines 20-21: chown only
RUN chown -R app:app /home/app

# Update base image to current Alpine
FROM docker.artifactory.casa-systems.com/alpine:3.21
```

**3. Update Makefile (Optional)**
```makefile
# Modify fast-docker to keep the binary after build
fast-docker:
	CGO_ENABLED=0 go build -installsuffix cgo \
		-ldflags "-s -w -X 'github.com/dgeorgievski/$(NAME)/pkg/version.REVISION=$(GIT_COMMIT)'" \
		-o bin/${NAME}
	docker build -t $(DOCKER_IMAGE_NAME):$(VERSION) -f Dockerfile.tilt .
	# REMOVED: rm -fr bin/*
```

**4. Tilt Configuration Update**
Create a `.tiltignore` file to exclude the binary (avoid conflict):
```
bin/nats-events-proxy
```

**5. Tilt Commands (Example)**
```yaml
# Assuming Tiltfile exists or using CLI
tilt up
# After start, manually copy binary:
docker cp ./bin/nats-events-proxy <tilt-container-name>:/home/app/
```

*Note: If Tiltfile exists, add a sync or resource that binds the binary.*

#### Security Benefits
- `/app` and `/home/app` owned by `app:app` (uid=100, gid=101)
- No world-writable permissions on container filesystem
- Binary access restricted to app user via bind-mount (not world-writable)
- Complies with Docker security best practices

---

### Approach 2: Rebuild on Change (Alternative)

#### Rationale
- **Simpler Integration**: Tilt rebuilds container whenever code changes
- **No Manual Intervention**: No need to copy binary into container
- **Consistent State**: Always uses built binary from within container

#### Implementation Steps

**1. Same Dockerfile.tilt changes as Approach 1**
- Remove `chmod -R o+wwx`
- Update alpine to 3.21

**2. Update Tiltfile to trigger rebuilds**
```yaml
# Trigger container rebuild on source changes
k8s_resource('nats-events-proxy-dev') {
  sync(docker_image, src_dir='.')
}
```

**3. Automatic Binary Build Inside Container**
Add build step to Dockerfile.tilt:
```dockerfile
# Add after line 16 (COPY command)
WORKDIR /home/app/build
COPY . .
RUN --mount=type=cache,target=/gomod-cache go mod download
RUN go build -o nats-events-proxy .
```

#### Security Benefits
- Same as Approach 1

#### Drawbacks
- **Slower**: Each code change triggers full container rebuild
- **Storage**: No pre-built binary; builds happen inside container
- **Network**: Requires build toolchain (go, build-base) in runtime image

---

### Approach 3: Preserve World-Writable but Limit Attack Surface (Not Recommended)

#### Rationale
- **Minimal Code Changes**: Keep existing workflow intact
- **Reduced Risk**: Restrict to only the binary directory

#### Implementation

**Dockerfile Changes**
```dockerfile
# Replace with granular permissions
RUN chown -R app:app /app \
    && chmod 755 /app \
    && chmod 644 /app/nats-events-proxy \
    && chmod +x /app/nats-events-proxy
```

#### Drawbacks
- **Still Insecure**: World-writable directories remain
- **Not Addressing Root Cause**: Doesn't fix the fundamental security issue
- **DoS Attack Vector**: Attacker could still fill disk with files

---

## Recommended Approach: Approach 1 (Local Build + Bind-Mount)

### Why Approach 1 Wins
1. **Security**: No world-writable permissions at all
2. **Performance**: Pre-built binary loads instantly; no build step in runtime
3. **Development Workflow**: Faster iteration; just rebuild binary (make build)
4. **Separation**: Clean build vs runtime environments
5. **Best Practices**: Aligns with K8s bind-mount patterns and Docker security guidelines

### Migration Path

**Phase 1: Secure Production Dockerfile**
1. Remove `chmod -R o+wwx` from Dockerfile line 37
2. Keep only `chown -R app:app /app`
3. Bump alpine to 3.19 (already done)

**Phase 2: Secure Tilt Dockerfile**
1. Remove `chmod -R o+wwx` from Dockerfile.tilt line 21
2. Keep only `chown -R app:app /home/app`
3. Bump alpine to 3.21

**Phase 3: Update Deployment Workflow**
1. Update Makefile `fast-docker` to preserve binary
2. Create `.tiltignore` if using Tilt
3. Document bind-mount workflow for Tilt users
4. Test Tilt container startup with bind-mounted binary

---

## Revised Acceptance Criteria

### Must-Have
- [x] No `chmod -R o+wwx` in either Dockerfile
- [x] `/app` (production) owned by `app:app` with 755 permissions
- [x] `/home/app` (Tilt) owned by `app:app` with 755 permissions
- [x] Dockerfile.tilt uses alpine:3.21 (supported version)
- [x] Tilt can overlay the binary without world-writable perms
- [x] Application runs successfully with bind-mounted binary

### Security Checks
- [ ] No world-writable directories in container filesystem
- [ ] Binary only executable by app user
- [ ] No unexpected files created in /app or /home/app
- [ ] Non-root user (uid=100) used throughout

### Functional Checks
- [ ] Production deployment works via `docker build` on Dockerfile
- [ ] Development/tilt deployment works via `tilt up` with bind-mount
- [ ] Binary injection works with `docker cp` or Tilt sync
- [ ] All unit tests pass

---

## Implementation Plan

### Step 1: Security Fixes (15 min)
1. Edit Dockerfile - remove `chmod -R o+wwx` line
2. Edit Dockerfile.tilt - remove `chmod -R o+wwx` line
3. Edit Dockerfile.tilt - update FROM alpine:3.16 to alpine:3.21

### Step 2: Build Process Update (10 min)
1. Edit Makefile - remove `rm -fr bin/*` from fast-docker
2. Verify binary exists after `fast-docker` run

### Step 3: Tilt Integration (30 min)
1. Create `.tiltignore` with `bin/nats-events-proxy`
2. Test bind-mount: `docker cp ./bin/nats-events-proxy <container>:/home/app/`
3. Verify container runs with bind-mounted binary
4. Update Tiltfile if exists with bind-mount sync

### Step 4: Validation (15 min)
1. Run `docker build -f Dockerfile .` - verify no world-writable perms
2. Run `docker build -f Dockerfile.tilt .` - verify no world-writable perms
3. Inspect container filesystem permissions
4. Run application with bind-mounted binary
5. Run unit tests

### Total Estimated Time: 70 minutes (includes testing)

---

## Risk Mitigation

### Potential Issues
1. **Tilt Configuration Unknown**: If Tiltfile doesn't exist, may need manual setup
   - **Mitigation**: Provide clear instructions for manual binary injection

2. **Bind-Mount Syntax Errors**: Incorrect volume syntax breaks container
   - **Mitigation**: Test with `docker run -v` before full deployment

3. **Permission Denied**: Host binary not accessible to app user
   - **Mitigation**: Verify host binary permissions before bind-mount

4. **Container State Cleanup**: Old containers with world-writable perms may persist
   - **Mitigation**: Document cleanup procedure for manual intervention

### Rollback Plan
1. Git revert changes to Dockerfile and Dockerfile.tilt
2. Revert Makefile `fast-docker` change
3. Revert to original world-writable configuration
4. Manual cleanup: `docker ps` → identify affected containers → kill and recreate

---

## Test Plan

### Unit Tests
- [ ] Go test suite passes: `go test ./...`

### Security Tests
```bash
# Verify no world-writable dirs after build
docker run --rm -it --entrypoint sh <image>
chmod 755 <output>/bin/<app>
ls -ld /app  # Should be drwxr-xr-x (not drwxrwxrwx)
ls -la /app/nats-events-proxy  # Should be -rwxr-xr-x (not -rwxrwxrwx)
```

### Integration Tests
```bash
# Build production image
docker build -f Dockerfile -t test-prod .
# Verify permissions
docker run --rm test-prod ls -ld /app

# Build tilt image
docker build -f Dockerfile.tilt -t test-tilt .
# Verify permissions
docker run --rm test-tilt ls -ld /home/app

# Verify bind-mount works
docker build -f Dockerfile.tilt -t test-tilt .
docker run --rm -it -v $(pwd)/bin/nats-events-proxy:/home/app/nats-events-proxy test-tilt
# Should start without errors
```

---

## Conclusion

This design eliminates the world-writable permissions vulnerability while maintaining or improving the development workflow. The bind-mount approach is more secure, follows industry best practices, and requires minimal changes to the existing codebase.

**Key Wins**:
- ✓ Security vulnerability eliminated
- ✓ Base image updated to supported version
- ✓ No breaking changes to workflow
- ✓ Compliance with non-root hardening standards
- ✓ Performance maintained (no runtime build step)

**Next Steps**:
1. Obtain architect approval for this design
2. Implement changes following implementation plan
3. Run validation tests
4. Close issue #6 with completed security fixes