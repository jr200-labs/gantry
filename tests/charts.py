import subprocess, unittest, yaml
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
IMAGE = 'registry.example/api@sha256:' + 'a'*64
def render(chart, **values):
    return subprocess.run(['helm','template','sample','--namespace','default',str(ROOT/'charts'/chart),'-f','-'],
        input=yaml.safe_dump({"image":IMAGE, **values}), text=True,capture_output=True)

class Profiles(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        subprocess.run(["helm", "dependency", "build", str(ROOT / "charts/application")], check=True)
    def test_cluster_root(self):
        def cluster(root):
            spec=dict(interval="10m",sourceRef=dict(kind="GitRepository",name="source"),path="./root",prune=True)
            return render("operator",enabled=True,requester=dict(name="client",namespace="apps"),
                          targets=[dict(namespace="apps",releases=["sample"])],
                          cluster=dict(enabled=True,secretsRoot=root,bootstrap={root:spec,"services":spec}))
        result=cluster("custom-root")
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertIn('GANTRY_SECRETS_ROOT, value: "custom-root"',result.stdout)
        self.assertIn('object.metadata.name == "custom-root"',result.stdout)
        for bad in ["services","bad/root","a"*64]:
            self.assertNotEqual(cluster(bad).returncode,0)
    def test_verifier(self):
        result=render("verifier",issuer="ca")
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertNotIn("DELIVERY_PROFILES",result.stdout)
        self.assertNotIn("kind: Role",result.stdout)
        result=render("binding",issuer="ca",url="http://sample.default.svc:8080")
        self.assertEqual(result.returncode,0,result.stderr)
        docs=list(yaml.safe_load_all(result.stdout))
        role=next(d for d in docs if d["kind"]=="Role" and d["metadata"]["name"]=="sample-delivery-check")
        self.assertEqual([(r["resources"][0],r["resourceNames"],r["verbs"]) for r in role["rules"]],
          [("gantrypolicies",["sample"],["get"]),("configmaps",["sample-gantry-endpoint"],["get"]),("deployments",["sample"],["get"])])
        self.assertNotEqual(render("binding",issuer="ca",url="http://other.default.svc:8080").returncode,0)
        result=render("operator",enabled=True,discovery=True,requester=dict(name="client",namespace="apps"))
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertNotIn("DELIVERY_MANAGED",result.stdout)
    def test_workloads(self):
        for profile, replicas, strategy in [('rolling',2,'RollingUpdate'),('worker',1,'Recreate'),('single-writer',1,'Recreate')]:
            result=render('application',profile=profile,replicas=replicas,sidecars=[dict(name='db',image=IMAGE,startupProbe={'tcpSocket':{'port':8000}})])
            self.assertEqual(result.returncode,0,result.stderr)
            deployment=next(d for d in yaml.safe_load_all(result.stdout) if d['kind']=='Deployment')
            self.assertEqual(deployment['spec']['strategy']['type'],strategy)
            pod=deployment['spec']['template']['spec']
            self.assertEqual(pod['initContainers'][0]['restartPolicy'],'Always')
            self.assertFalse(pod['automountServiceAccountToken'])
    def test_operator_permissions(self):
        for enabled in (False,True):
            result=render('operator',enabled=enabled,requester=dict(name='client',namespace='apps'),targets=[dict(namespace='apps',releases=['sample'])])
            self.assertEqual(result.returncode,0,result.stderr)
            docs=list(yaml.safe_load_all(result.stdout))
            deploy=next(d for d in docs if d['kind']=='Deployment')
            self.assertEqual(deploy['spec']['replicas'],int(enabled))
            patches=[r for d in docs for r in d.get('rules',[]) if 'patch' in r['verbs']]
            self.assertEqual(len(patches),int(enabled))
            if enabled:self.assertEqual(patches[0]['resourceNames'],['sample'])
            self.assertFalse(any('secrets' in r['resources'] for d in docs for r in d.get('rules',[])))
    def test_preflight_and_restore(self):
        checks=dict(enabled=True,policy="a"*64,image=IMAGE,strategy="rolling",requireDigest=True)
        rendered=render("application",deliveryChecks=checks)
        self.assertEqual(rendered.returncode,0,rendered.stderr)
        hooks={d["metadata"]["annotations"]["helm.sh/hook"]:d for d in yaml.safe_load_all(rendered.stdout) if d["kind"]=="Job"}
        self.assertEqual(set(hooks),{"pre-upgrade","test","post-rollback"})
        probe,=hooks["pre-upgrade"]["spec"]["template"]["spec"]["initContainers"]
        self.assertEqual(probe["image"],IMAGE)
        self.assertEqual(probe["imagePullPolicy"],"Always")
        self.assertNotIn("volumeMounts",probe)
        self.assertEqual(hooks["post-rollback"]["metadata"]["annotations"]["helm.sh/hook-delete-policy"],"before-hook-creation")
        verify=hooks["test"]["metadata"]["annotations"]
        self.assertEqual(verify["helm.sh/hook-delete-policy"],"before-hook-creation")
        self.assertEqual(verify["gantry.jr200-labs.github.io/candidate"], IMAGE.split("@")[1])
        self.assertNotEqual(render("application",image="example/api:v1",deliveryChecks=checks).returncode,0)
        checks.update(requireDigest=False,policy="disabled")
        result=render("application",image="example/api:v1",deliveryChecks=checks)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertIn('candidate: "example/api:v1"',result.stdout)

    def test_reject_invalid(self):
        for opts in [dict(profile='single-writer'),dict(profile='progressive'),dict(replicas=1),dict(sidecars=[{}])]:
            self.assertNotEqual(render('application',**opts).returncode,0,opts)

if __name__=='__main__': unittest.main()
