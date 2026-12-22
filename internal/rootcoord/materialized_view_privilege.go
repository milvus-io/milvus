package rootcoord

import (
	"context"

	"github.com/casbin/casbin/v2"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/proxy/privilege"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Resolve the source alias under the DDL lock before authorizing the source.
// Use the same expanded grants and policy matcher as the public RPC interceptor.
func (c *Core) authorizeMaterializedView(ctx context.Context, db, name string, create bool) error {
	if !Params.CommonCfg.AuthorizationEnabled.GetAsBool() {
		return nil
	}
	user, err := contextutil.GetCurUserFromContext(ctx)
	if err != nil || user == "" {
		return merr.WrapErrPrivilegeNotAuthenticated("materialized view DDL requires an authenticated user")
	}
	if user == util.UserRoot && !Params.CommonCfg.RootShouldBindRole.GetAsBool() {
		return nil
	}
	users, err := c.meta.SelectUser(ctx, util.DefaultTenant, &milvuspb.UserEntity{Name: user}, true)
	if err != nil {
		return err
	}
	roles := []string{util.RolePublic}
	for _, u := range users {
		for _, r := range u.Roles {
			if r.Name == util.RoleAdmin {
				return nil
			}
			roles = append(roles, r.Name)
		}
	}
	grants, err := c.meta.ListPolicy(ctx, util.DefaultTenant)
	if err != nil {
		return err
	}
	groups, err := c.getDefaultAndCustomPrivilegeGroups(ctx)
	if err != nil {
		return err
	}
	byName := make(map[string][]*milvuspb.PrivilegeEntity, len(groups))
	for _, g := range groups {
		byName[g.GroupName] = g.Privileges
	}
	grants, err = c.expandPrivilegeGroups(ctx, grants, byName)
	if err != nil {
		return err
	}
	engine, err := casbin.NewEnforcer(privilege.GetPolicyModel(privilege.ModelStr))
	if err != nil {
		return err
	}
	privilege.InitPrivilegeGroups()
	engine.AddFunction("dbMatch", privilege.DBMatchFunc)
	engine.AddFunction("privilegeGroupContains", privilege.PrivilegeGroupContains)
	for _, g := range grants {
		if _, err := engine.AddPolicy(g.GetRole().GetName(), funcutil.PolicyForResource(g.GetDbName(), g.GetObject().GetName(), g.GetObjectName()), g.GetGrantor().GetPrivilege().GetName()); err != nil {
			return err
		}
	}
	check := func(obj commonpb.ObjectType, name string, action commonpb.ObjectPrivilege) error {
		resource := funcutil.PolicyForResource(db, obj.String(), name)
		for _, role := range roles {
			allowed, err := engine.Enforce(role, resource, action.String())
			if err != nil {
				return err
			}
			if allowed {
				return nil
			}
		}
		return merr.WrapErrPrivilegeNotPermitted("missing %s on %s", action.String(), resource)
	}
	if create {
		if err := check(commonpb.ObjectType_Global, util.AnyWord, commonpb.ObjectPrivilege_PrivilegeCreateMaterializedView); err != nil {
			return err
		}
		return check(commonpb.ObjectType_Collection, name, commonpb.ObjectPrivilege_PrivilegeQuery)
	}
	return check(commonpb.ObjectType_Global, util.AnyWord, commonpb.ObjectPrivilege_PrivilegeDropMaterializedView)
}
