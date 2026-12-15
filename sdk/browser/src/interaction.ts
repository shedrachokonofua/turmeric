import { uuidv7 } from "./identity.ts";
const key=Symbol.for("turmeric.interaction");
export function interaction(){
 const current=Reflect.get(globalThis,key);
 return current && Date.now()<current.until ? {$interaction_id:current.id}:{};
}
export function trackInteractions(){
 if(typeof document==="undefined"||Reflect.has(globalThis,key))return;
 const current={until:0,id:""};
 Reflect.set(globalThis,key,current);
 for(const name of ["click","change","submit"]) document.addEventListener(name,()=>{
 current.id=uuidv7();current.until=Date.now()+2500;
 },true);
}
