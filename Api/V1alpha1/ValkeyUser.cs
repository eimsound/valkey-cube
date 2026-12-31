/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

using System.Text.Json.Serialization;
using k8s.Models;
using KubeMachinery.Annotations;
using KubeMachinery.Schema;

namespace ValkeyCube.Api.V1alpha1;

/// <summary>
/// Defines an application ACL user bound to a ValkeyCluster or ValkeySentinel.
/// </summary>
[KubebuilderXValidation(
    Rule = "self.targetRef == oldSelf.targetRef",
    Message = "targetRef is immutable after creation")]
[KubebuilderXValidation(
    Rule = "self.username == oldSelf.username",
    Message = "username is immutable after creation")]
public sealed partial class ValkeyUserSpec
{
    [JsonPropertyName("targetRef")]
    [KubebuilderValidation(Required = true)]
    public ValkeyTargetReference TargetRef { get; set; } = new();

    [JsonPropertyName("username")]
    [KubebuilderValidation(Required = true, MinLength = 1, MaxLength = 64, Pattern = "^[a-zA-Z0-9._-]+$")]
    public string Username { get; set; } = string.Empty;

    [JsonPropertyName("enabled")]
    [KubebuilderDefault(true)]
    public bool Enabled { get; set; } = true;

    [JsonPropertyName("passwordSecretRef")]
    [KubebuilderValidation(Required = true)]
    public SecretKeyReference PasswordSecretRef { get; set; } = new();

    /// <summary>
    /// Valkey ACL command, key, and channel permission tokens (e.g. "+@read", "+@write", "~app:*").
    /// </summary>
    [JsonPropertyName("aclRules")]
    [KubebuilderValidation(Required = true, MinItems = 1, MaxItems = 64)]
    public List<string> AclRules { get; set; } = [];

    /// <summary>
    /// Terminate active client sessions for this user when disabled or deleted.
    /// </summary>
    [JsonPropertyName("disconnectOnRevoke")]
    [KubebuilderDefault(true)]
    public bool DisconnectOnRevoke { get; set; } = true;
}

/// <summary>A verified login denial awaiting Event creation.</summary>
public sealed partial class ValkeyPendingDenial
{
    [JsonPropertyName("userVersion")]
    [KubebuilderValidation(Required = true)]
    public string UserVersion { get; set; } = string.Empty;

    [JsonPropertyName("member")]
    [KubebuilderValidation(Required = true)]
    public string Member { get; set; } = string.Empty;

    [JsonPropertyName("aclSecretVersion")]
    [KubebuilderValidation(Required = true)]
    public string AclSecretVersion { get; set; } = string.Empty;

    [JsonPropertyName("confirmedAt")]
    [KubebuilderValidation(Required = true)]
    public DateTime ConfirmedAt { get; set; }
}

/// <summary>
/// Observed convergence status of <see cref="ValkeyUser"/> (never stores secrets or hashes).
/// </summary>
public sealed partial class ValkeyUserStatus
{
    public const int PendingLimit = 2048;

    [JsonPropertyName("observedGeneration")]
    public long? ObservedGeneration { get; set; }

    [JsonPropertyName("targetUid")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? TargetUid { get; set; }

    [JsonPropertyName("appliedRevision")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? AppliedRevision { get; set; }

    [JsonPropertyName("appliedMembers")]
    public int? AppliedMembers { get; set; }

    [JsonPropertyName("failedMembers")]
    [KubebuilderValidation(MaxItems = 256)]
    public List<string>? FailedMembers { get; set; }

    /// <summary>First resource version observed for this disable or deletion, stable across status writes.</summary>
    [JsonPropertyName("denialVersion")]
    public string? DenialVersion { get; set; }

    [JsonPropertyName("denialOnDelete")]
    public bool? DenialOnDelete { get; set; }

    /// <summary>Members whose denial Event was delivered for denialVersion.</summary>
    [JsonPropertyName("deniedMembers")]
    [KubebuilderValidation(ListType = "atomic", MaxItems = 2048)]
    public List<string>? DeniedMembers { get; set; }

    [JsonPropertyName("pendingDenials")]
    [KubebuilderValidation(ListType = "atomic", MaxItems = PendingLimit)]
    public List<ValkeyPendingDenial>? PendingDenials { get; set; }

    [JsonPropertyName("conditions")]
    [KubebuilderValidation(ListType = "map", ListMapKeys = ["type"], MaxItems = 16)]
    public List<V1Condition>? Conditions { get; set; }
}

/// <summary>
/// ValkeyUser is the Schema for declarative Valkey ACL users.
/// </summary>
// +genclient
// +kubebuilder:ac:generate=true
[KubebuilderObject(Root = true)]
[KubebuilderResource(
    Group = "valkey.valkey-cube.io",
    Version = "v1alpha1",
    Kind = "ValkeyUser",
    Plural = "valkeyusers",
    ShortNames = ["vku"],
    Scope = ResourceScope.Namespaced)]
[KubebuilderSubresourceStatus]
[KubebuilderPrintColumn(Name = "Target", Type = "string", JsonPath = ".spec.targetRef.name")]
[KubebuilderPrintColumn(Name = "User", Type = "string", JsonPath = ".spec.username")]
[KubebuilderPrintColumn(Name = "Enabled", Type = "boolean", JsonPath = ".spec.enabled")]
[KubebuilderPrintColumn(Name = "Age", Type = "date", JsonPath = ".metadata.creationTimestamp")]
public partial class ValkeyUser : CustomResource<ValkeyUserSpec, ValkeyUserStatus>
{
    public ValkeyUser()
    {
        ApiVersion = GroupVersionInfo.GroupVersion.ApiVersion;
        Kind = "ValkeyUser";
    }
}
