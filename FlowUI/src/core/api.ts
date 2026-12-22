export type Config={application:string; contextPath:string; apiBasePath:string};
export async function request<T>(path:string, init?:RequestInit):Promise<T>{
 const response=await fetch(path,{...init,headers:{Accept:'application/json',...init?.headers}});
 if(!response.ok){const error=await response.json().catch(()=>null);throw new Error(error?.message||'Request failed: '+response.status);}
 const body=await response.text();
 return (body.trim()?JSON.parse(body):undefined) as T;
}
export async function loadConfig():Promise<Config>{
 const config=await request<Config>(import.meta.env.DEV?'/ui/config':'./config');
 if(import.meta.env.DEV)return {...config,apiBasePath:'/api',contextPath:'/flow-gateway'};
 return config;
}
